package org.pilot.filesystem;

import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.pilot.PilotUtil;

import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;

public class ShadowFilesTest {
    private static final AtomicInteger IDS = new AtomicInteger(500_000);

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();
    private Path data;
    private final int id = IDS.incrementAndGet();

    private interface Body {
        void run() throws Exception;
    }

    @Before
    public void setUp() throws IOException {
        System.setProperty("pilot.shadow.dir", tmp.newFolder("shadow").getPath());
        data = tmp.newFolder("data").toPath();
        write(data.resolve("a"), "aaa");
        Files.createDirectory(data.resolve("d"));
        write(data.resolve("d/x"), "xxx");
    }

    private static void write(Path p, String s) throws IOException {
        Files.write(p, s.getBytes(StandardCharsets.UTF_8));
    }

    private static String read(Path p) throws IOException {
        return new String(ShadowFiles.readAllBytes(p), StandardCharsets.UTF_8);
    }

    private String snapshot() throws IOException {
        StringBuilder s = new StringBuilder();
        List<Path> all = new ArrayList<>();
        Files.walk(data).sorted().forEach(all::add);
        for (Path p : all) {
            s.append(data.relativize(p)).append('=')
                    .append(Files.isRegularFile(p) ? new String(Files.readAllBytes(p)) : "dir").append(';');
        }
        return s.toString();
    }

    /** Runs body in pilot mode and checks that production files are untouched. */
    private void pilot(Body body) throws Exception {
        String before = snapshot();
        try (Scope ignored = PilotUtil.getPilotContextInternal(Context.root(), id).makeCurrent()) {
            body.run();
        }
        assertEquals("a pilot run changed production files", before, snapshot());
    }

    private List<String> names(Path dir) throws IOException {
        return Arrays.asList(ShadowFile.list(dir.toFile()));
    }

    @Test
    public void writesArePrivateAndVisibleToThePilot() throws Exception {
        Path a = data.resolve("a");
        pilot(() -> {
            assertEquals("aaa", read(a));
            ShadowFiles.write(a, "b".getBytes(), StandardOpenOption.APPEND);
            assertEquals("aaab", read(a));
            assertEquals(4, ShadowFiles.size(a));
            try (FileChannel c = ShadowFiles.open(a, StandardOpenOption.WRITE)) {
                c.write(ByteBuffer.wrap("Z".getBytes()), 0);
            }
            assertEquals("Zaab", read(a));
            ShadowFiles.newOutputStream(a).close();
            assertEquals(0, ShadowFiles.size(a));
        });
        assertEquals("aaa", read(a));
    }

    /** The start id differs, because the ids determine the position in hash tables. */
    @Test
    public void startOfARunKeepsItsFiles() throws Exception {
        for (int distance : new int[]{2, 16, 32, 64, 256, 1024}) {
            int old = IDS.addAndGet(5000);
            for (int run : new int[]{old, old + distance}) {
                try (Scope ignored = PilotUtil.getPilotContextInternal(Context.root(), run).makeCurrent()) {
                    ShadowFiles.createDirectory(data.resolve("new"));
                    assertTrue("run " + distance + " after the last one", ShadowFiles.exists(data.resolve("new")));
                }
            }
        }
    }

    @Test
    public void openOptionsKeepTheirMeaning() throws Exception {
        pilot(() -> {
            assertThrows(FileAlreadyExistsException.class, () -> ShadowFiles.createFile(data.resolve("a")));
            assertThrows(NoSuchFileException.class,
                    () -> ShadowFiles.open(data.resolve("none"), StandardOpenOption.WRITE));
            assertThrows(NoSuchFileException.class,
                    () -> ShadowFiles.newOutputStream(data.resolve("nodir/f")));
            ShadowFiles.createFile(data.resolve("new"));
            assertEquals(Arrays.asList("a", "d", "new"), names(data));
        });
    }

    @Test
    public void deletedFilesStayDeleted() throws Exception {
        pilot(() -> {
            ShadowFiles.delete(data.resolve("a"));
            assertFalse(ShadowFiles.exists(data.resolve("a")));
            assertThrows(NoSuchFileException.class, () -> ShadowFiles.newInputStream(data.resolve("a")));
            assertFalse(ShadowFiles.deleteIfExists(data.resolve("a")));
            assertThrows(DirectoryNotEmptyException.class, () -> ShadowFiles.delete(data.resolve("d")));
            ShadowFiles.delete(data.resolve("d/x"));
            ShadowFiles.delete(data.resolve("d"));
            assertEquals(Arrays.asList(), names(data));
            ShadowFiles.createDirectories(data.resolve("d/e"));
            assertEquals("old content must not reappear", Arrays.asList("e"), names(data.resolve("d")));
            ShadowFiles.write(data.resolve("a"), "new".getBytes());
            assertEquals("new", read(data.resolve("a")));
        });
        assertTrue(Files.exists(data.resolve("a")));
    }

    @Test
    public void moveFilesAndDirectories() throws Exception {
        pilot(() -> {
            assertThrows(FileAlreadyExistsException.class,
                    () -> ShadowFiles.move(data.resolve("a"), data.resolve("d")));
            ShadowFiles.move(data.resolve("a"), data.resolve("b"));
            assertEquals("aaa", read(data.resolve("b")));
            assertFalse(ShadowFiles.exists(data.resolve("a")));
            ShadowFiles.write(data.resolve("b"), "!".getBytes(), StandardOpenOption.APPEND);
            assertTrue(ShadowFile.renameTo(data.resolve("d").toFile(), data.resolve("d2").toFile()));
            assertEquals("xxx", read(data.resolve("d2/x")));
            assertEquals(Arrays.asList("b", "d2"), names(data));
        });
    }

    @Test
    public void linksDoNotLeakWrites() throws Exception {
        pilot(() -> {
            ShadowFiles.createLink(data.resolve("l"), data.resolve("a"));
            assertEquals("aaa", read(data.resolve("l")));
            ShadowFiles.write(data.resolve("l"), "b".getBytes(), StandardOpenOption.APPEND);
            assertEquals("aaab", read(data.resolve("l")));
            assertEquals("aaa", read(data.resolve("a")));
        });
    }

    @Test
    public void javaIoFiles() throws Exception {
        File a = data.resolve("a").toFile();
        pilot(() -> {
            try (RandomAccessFile r = new RandomAccessFile(ShadowFile.forAccess(a, "rw"), "rw")) {
                r.write('Q');
            }
            assertEquals("Qaa", read(a.toPath()));
            try (FileOutputStream o = new FileOutputStream(ShadowFile.forWrite(a, true), true)) {
                o.write('R');
            }
            assertEquals("QaaR", read(a.toPath()));
            assertTrue(ShadowFile.delete(a));
            assertFalse(ShadowFile.exists(a));
            assertTrue(ShadowFile.mkdirs(data.resolve("m/n").toFile()));
            assertTrue(ShadowFile.isDirectory(data.resolve("m").toFile()));
        });
    }

    @Test
    public void walkSeesTheMergedTree() throws Exception {
        pilot(() -> {
            ShadowFiles.write(data.resolve("d/y"), "y".getBytes());
            ShadowFiles.delete(data.resolve("a"));
            List<Path> seen = new ArrayList<>();
            ShadowFiles.walkFileTree(data, new SimpleFileVisitor<Path>() {
                @Override
                public FileVisitResult visitFile(Path f, BasicFileAttributes attrs) {
                    seen.add(f);
                    return FileVisitResult.CONTINUE;
                }
            });
            assertEquals(Arrays.asList(data.resolve("d/x"), data.resolve("d/y")), seen);
        });
    }

    @Test
    public void aDirectoryKeepsItsNameAndContents() throws Exception {
        pilot(() -> {
            ShadowFiles.createDirectory(data.resolve("d/new")); // d is now a private directory
            assertEquals("the path of production", data.toRealPath().resolve("d"),
                    ShadowFiles.toRealPath(data.resolve("d")));
            try (java.util.stream.Stream<Path> s = ShadowFiles.list(ShadowFiles.toRealPath(data.resolve("d")))) {
                assertEquals(2, s.count());
            }
        });
    }

    @Test
    public void oneViewBehindASymbolicLink() throws Exception {
        Path link = Files.createSymbolicLink(tmp.getRoot().toPath().resolve("link"), data);
        pilot(() -> {
            ShadowFiles.write(link.resolve("d/x"), "private".getBytes());
            assertEquals("private", read(data.resolve("d/x")));
            assertTrue(ShadowFile.delete(data.resolve("a").toFile()));
            assertFalse(ShadowFiles.exists(link.resolve("a")));
        });
    }

    @Test
    public void aCopyIsIndependentOfItsSource() throws Exception {
        pilot(() -> {
            ShadowFiles.write(data.resolve("one"), "1".getBytes());
            ShadowFiles.copy(data.resolve("one"), data.resolve("two"));
            ShadowFiles.write(data.resolve("one"), "x".getBytes(), StandardOpenOption.APPEND);
            assertEquals("1x", read(data.resolve("one")));
            assertEquals("1", read(data.resolve("two")));
        });
    }

    @Test
    public void productionModeIsUnchanged() throws Exception {
        ShadowFiles.write(data.resolve("p"), "p".getBytes());
        assertTrue(Files.exists(data.resolve("p")));
        ShadowFiles.move(data.resolve("p"), data.resolve("q"));
        assertTrue(ShadowFile.delete(data.resolve("q").toFile()));
        assertFalse(Files.exists(data.resolve("q")));
    }

    /** Channels have no finalizer, so files that a run leaves open would stay open for ever. */
    @Test
    public void filesOfARunAreClosedAtItsEnd() throws Exception {
        List<java.nio.channels.Channel> open = new ArrayList<>();
        java.util.concurrent.CountDownLatch opened = new java.util.concurrent.CountDownLatch(1);
        Context ctx = PilotUtil.newRun();
        try (Scope ignored = ctx.makeCurrent()) {
            PilotUtil.startThread(new Thread(() -> {
                try {
                    open.add(ShadowFiles.open(data.resolve("a"), StandardOpenOption.READ));
                    open.add(ShadowFiles.newByteChannel(data.resolve("d/x"), StandardOpenOption.WRITE));
                    RandomAccessFile f = new RandomAccessFile(ShadowFile.forAccess(data.resolve("log").toFile(), "rw"), "rw");
                    PrivateFiles.created(f);
                    open.add(f.getChannel());
                } catch (IOException e) {
                    throw new IllegalStateException(e);
                } finally {
                    opened.countDown();
                }
            }));
        }
        opened.await();
        PilotUtil.waitUntilPilotExecutionFinished(ctx);
        assertEquals(3, open.size());
        for (int i = 0; i < 100 && open.stream().anyMatch(java.nio.channels.Channel::isOpen); i++) {
            Thread.sleep(50);
        }
        assertTrue(open.stream().noneMatch(java.nio.channels.Channel::isOpen));
        assertFalse(Files.exists(data.resolve("log")));
    }
}
