package org.pilot.filesystem;

import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;
import org.pilot.PilotUtil;
import org.pilot.State;
import org.pilot.concurrency.LocalRegistry;
import org.pilot.concurrency.ThreadManager;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.Arrays;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;

/** Production takes over the files that a pilot run has written if the content is the same. */
public class ReusedFileTest {
    private static final AtomicInteger IDS = new AtomicInteger(700_000);
    private static final int SIZE = 3_000_000;

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();
    /** Unique for each test. */
    private final String name = "f" + IDS.incrementAndGet();
    private Path data;
    private Path file;
    private byte[] content;
    private Object written;

    private interface Body {
        void run() throws Exception;
    }

    @Before
    public void setUp() throws Exception {
        System.setProperty("pilot.shadow.dir", tmp.newFolder("shadow").getPath());
        ThreadManager.setRegistry(new LocalRegistry());
        data = tmp.newFolder("data").toPath();
        file = data.resolve("index.2").resolve(name);
        Files.createDirectory(file.getParent());
        content = new byte[SIZE];
        new Random(1).nextBytes(content);
    }

    private int pilot(Body body) throws Exception {
        int id = IDS.incrementAndGet();
        try (Scope ignored = PilotUtil.getPilotContextInternal(Context.root(), id).makeCurrent()) {
            body.run();
        }
        return id;
    }

    /** A finished run that has written b to a file of the same name in another directory. */
    private Path pilotWrites(byte[] b) throws Exception {
        int id = pilot(() -> {
            Path dir = data.resolve("index.1");
            ShadowFiles.createDirectory(dir);
            try (OutputStream out = ShadowFiles.newOutputStream(dir.resolve(name))) {
                out.write(b);
            }
        });
        Path shadow = ShadowFileSystem.directory(id).resolve(data.toRealPath().toString().substring(1)).resolve("index.1").resolve(name);
        written = key(shadow);
        finish(id);
        return shadow;
    }

    private static void finish(int id) throws Exception {
        java.lang.reflect.Method m = ThreadManager.class.getDeclaredMethod("cleanup", int.class);
        m.setAccessible(true);
        m.invoke(null, id);
    }

    private static Object key(Path p) throws IOException {
        return Files.getAttribute(p, "unix:fileKey");
    }

    private void assertReused(boolean expected) throws IOException {
        assertEquals("taken over", expected, written.equals(key(file)));
    }

    private static void write(OutputStream out, byte[] b, int from, int to) throws IOException {
        for (int i = from; i < to; ) {
            int n = Math.min(to - i, 1 + (i * 7) % 20_000);
            out.write(b, i, n);
            i += n;
        }
    }

    @Test
    public void sameContentIsNotWrittenAgain() throws Exception {
        Path shadow = pilotWrites(content);
        long before = System.currentTimeMillis();
        try (OutputStream out = ShadowFiles.newOutputStream(file, StandardOpenOption.WRITE, StandardOpenOption.CREATE_NEW)) {
            out.write(content[0]);
            write(out, content, 1, SIZE);
            assertEquals("nothing is written", 0, Files.size(file));
        }
        assertReused(true);
        assertArrayEquals(content, Files.readAllBytes(file));
        assertFalse(Files.exists(shadow));
        assertTrue("a new file", Files.getLastModifiedTime(file).toMillis() >= before - 1000);

        Files.delete(file);
        try (OutputStream out = ShadowFiles.newOutputStream(file)) {
            assertFalse("only once", out instanceof ReusedFile);
        }
    }

    @Test
    public void everyDifferenceCounts() throws Exception {
        for (int at : new int[]{0, 5000, SIZE / 2, SIZE - 1}) {
            pilotWrites(content);
            byte[] other = content.clone();
            other[at]++;
            try (OutputStream out = ShadowFiles.newOutputStream(file)) {
                write(out, other, 0, SIZE);
            }
            assertReused(false);
            assertArrayEquals("difference at " + at, other, Files.readAllBytes(file));
            Files.delete(file);
        }
        for (byte[] other : new byte[][]{Arrays.copyOf(content, SIZE - 1), Arrays.copyOf(content, SIZE + 1), {}}) {
            pilotWrites(content);
            try (OutputStream out = ShadowFiles.newOutputStream(file)) {
                out.write(other);
            }
            assertReused(false);
            assertArrayEquals("length " + other.length, other, Files.readAllBytes(file));
            Files.delete(file);
        }
    }

    @Test
    public void theRightOneOfSeveralFilesIsFound() throws Exception {
        byte[] other = content.clone();
        other[100_000]++;
        int id = pilot(() -> {
            for (String d : new String[]{"x", "y", "z"}) {
                ShadowFiles.createDirectory(data.resolve(d));
                ShadowFiles.write(data.resolve(d).resolve(name), d.equals("y") ? content : other);
            }
        });
        written = key(ShadowFileSystem.directory(id).resolve(data.toRealPath().toString().substring(1)).resolve("y").resolve(name));
        finish(id);
        try (OutputStream out = ShadowFiles.newOutputStream(file)) {
            write(out, content, 0, SIZE);
        }
        assertReused(true);
        assertArrayEquals(content, Files.readAllBytes(file));
    }

    @Test
    public void othersSeeWhatIsWritten() throws Exception {
        Body[] readers = {
                () -> assertEquals(1000, ShadowFiles.size(file)),
                () -> assertEquals(1000, ShadowFile.length(file.toFile())),
                () -> assertEquals(1000, ShadowFiles.readAllBytes(file).length),
                () -> assertEquals(1000, Files.size(ShadowFile.forRead(file.toFile()).toPath())),
                () -> pilot(() -> assertEquals(1000, ShadowFiles.size(file)))};
        for (Body reader : readers) {
            pilotWrites(content);
            try (OutputStream out = ShadowFiles.newOutputStream(file)) {
                write(out, content, 0, 1000);
                reader.run();
                write(out, content, 1000, SIZE);
            }
            assertReused(false);
            assertArrayEquals(content, Files.readAllBytes(file));
            Files.delete(file);
        }
    }

    @Test
    public void deletedOrRenamedFilesDoNotComeBack() throws Exception {
        pilotWrites(content);
        try (OutputStream out = ShadowFiles.newOutputStream(file)) {
            out.write(content);
            ShadowFiles.delete(file);
        }
        assertFalse(Files.exists(file));

        pilotWrites(content);
        Path moved = data.resolve("moved");
        try (OutputStream out = ShadowFiles.newOutputStream(file)) {
            out.write(content, 0, 1000);
            ShadowFiles.move(file, moved, StandardCopyOption.ATOMIC_MOVE);
            out.write(content, 1000, SIZE - 1000);
        }
        assertFalse(Files.exists(file));
        assertArrayEquals(content, Files.readAllBytes(moved));
    }

    @Test
    public void fileThatTheRunCanStillWriteIsCopied() throws Exception {
        Path shadow = pilotWrites(content);
        try (FileOutputStream straggler = new FileOutputStream(shadow.toFile(), true)) {
            ShadowFiles.write(file, new byte[0]);
            Files.delete(file);
            try (OutputStream out = ShadowFiles.newOutputStream(file)) {
                out.write(content);
            }
            straggler.write(1);
        }
        assertReused(false);
        assertArrayEquals(content, Files.readAllBytes(file));
    }

    @Test
    public void unfinishedRunsAndOtherOpenModesAreLeftAlone() throws Exception {
        pilot(() -> ShadowFiles.write(data.resolve(name), content));
        try (OutputStream out = ShadowFiles.newOutputStream(file)) {
            assertFalse(out instanceof ReusedFile);
        }
        Files.delete(file);

        pilotWrites(content);
        Files.write(file, new byte[]{1});
        ShadowFiles.newOutputStream(file, StandardOpenOption.APPEND).close();
        assertEquals(1, Files.size(file));
        assertThrows(FileAlreadyExistsException.class,
                () -> ShadowFiles.newOutputStream(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE));
        try (OutputStream out = ShadowFiles.newOutputStream(file)) {
            assertFalse("replacing a file keeps its links and permissions", out instanceof ReusedFile);
        }
    }

    @Test
    public void permissionsAreThoseOfANewFile() throws Exception {
        Path shadow = pilotWrites(content);
        Files.setPosixFilePermissions(shadow, PosixFilePermissions.fromString("rw-------"));
        OutputStream out = ShadowFiles.newOutputStream(file);
        Object expected = Files.getPosixFilePermissions(file);
        out.write(content);
        out.close();
        out.close();
        assertReused(true);
        assertEquals(expected, Files.getPosixFilePermissions(file));
    }

    @Test
    public void fileOutputStreams() throws Exception {
        File f = file.toFile();
        pilotWrites(content);
        try (FileOutputStream out = ShadowFile.create(f)) {
            out.write(content);
            assertEquals(0, Files.size(file));
        }
        assertReused(true);
        assertArrayEquals(content, Files.readAllBytes(file));
        Files.delete(file);

        pilotWrites(content);
        try (FileOutputStream out = ShadowFile.create(f.getPath(), false)) {
            out.write(content, 0, 10);
            assertEquals(10, ShadowFile.getChannel(out).position());
            ShadowFile.getChannel(out).write(ByteBuffer.wrap(content, 10, 10));
            out.write(content, 20, SIZE - 20);
        }
        assertReused(false);
        assertArrayEquals(content, Files.readAllBytes(file));
    }

    @Test
    public void copyOfAStream() throws Exception {
        pilotWrites(content);
        assertEquals(SIZE, ShadowFiles.copy(new ByteArrayInputStream(content), file));
        assertReused(true);
        assertThrows(FileAlreadyExistsException.class, () -> ShadowFiles.copy(new ByteArrayInputStream(content), file));
        pilotWrites(content);
        assertEquals(SIZE, ShadowFiles.copy(new ByteArrayInputStream(content), file, StandardCopyOption.REPLACE_EXISTING));
        assertReused(true);
    }

    /** A new run gets its own copy of a stream that production is writing to. */
    @Test
    public void newRunDoesNotWriteToTheFileOfProduction() throws Exception {
        for (boolean plain : new boolean[]{false, true}) {
            pilotWrites(content);
            try (OutputStream out = plain ? ShadowFile.create(file.toFile()) : ShadowFiles.newOutputStream(file)) {
                out.write(content, 0, 1000);
                pilot(() -> {
                    OutputStream mine = (OutputStream) State.copy(out);
                    assertNotSame(out, mine);
                    mine.write(new byte[500]);
                    mine.close();
                    assertEquals(1500, ShadowFiles.size(file));
                });
                assertEquals(1000, Files.size(file));
                out.write(content, 1000, SIZE - 1000);
            }
            assertArrayEquals(content, Files.readAllBytes(file));
            Files.delete(file);
        }
    }
}
