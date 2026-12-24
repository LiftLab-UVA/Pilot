package org.pilot.filesystem;

import org.pilot.PilotUtil;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.channels.FileChannel;
import java.nio.channels.SeekableByteChannel;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.nio.file.CopyOption;
import java.nio.file.DirectoryIteratorException;
import java.nio.file.DirectoryStream;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.FileStore;
import java.nio.file.FileSystems;
import java.nio.file.FileVisitOption;
import java.nio.file.FileVisitResult;
import java.nio.file.FileVisitor;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.PathMatcher;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

/**
 * Replacement for java.nio.file.Files. The engine redirects a call Files.m(...) to the method with
 * the same signature in this class. In production, every method calls Files.
 */
public final class ShadowFiles {
    private ShadowFiles() {
    }

    private static boolean pilot() {
        return PilotUtil.isDryRun();
    }

    private static ShadowFileSystem fs() {
        return ShadowFileSystem.current();
    }

    private static Path read(Path p) {
        return pilot() ? fs().forRead(p) : p;
    }

    /** Path to read the content or the size of p from. */
    private static Path content(Path p) {
        return ReusedFile.settle(read(p));
    }

    // ---- open ----

    /** Path to open p with; for writes, creates the private copy. */
    private static Path open(Path p, Iterable<? extends OpenOption> options) throws IOException {
        ReusedFile.settle(p);
        if (!pilot()) {
            return p;
        }
        boolean write = false;
        boolean create = false;
        boolean createNew = false;
        boolean truncate = false;
        for (OpenOption o : options) {
            write |= o == StandardOpenOption.WRITE || o == StandardOpenOption.APPEND;
            create |= o == StandardOpenOption.CREATE;
            createNew |= o == StandardOpenOption.CREATE_NEW;
            truncate |= o == StandardOpenOption.TRUNCATE_EXISTING;
            if (o == StandardOpenOption.DELETE_ON_CLOSE) {
                write = true;
            }
        }
        if (!write) {
            return fs().forRead(p);
        }
        boolean exists = fs().exists(p);
        if (createNew && exists) {
            throw new FileAlreadyExistsException(p.toString());
        }
        if (!exists && !create && !createNew) {
            throw new NoSuchFileException(p.toString());
        }
        return fs().forWrite(p, !truncate);
    }

    public static FileChannel open(Path p, OpenOption... options) throws IOException {
        return PrivateFiles.opened(FileChannel.open(open(p, Arrays.asList(options)), options));
    }

    public static FileChannel open(Path p, Set<? extends OpenOption> options, FileAttribute<?>... attrs)
            throws IOException {
        return PrivateFiles.opened(FileChannel.open(open(p, options), options, attrs));
    }

    public static SeekableByteChannel newByteChannel(Path p, OpenOption... options) throws IOException {
        return PrivateFiles.opened(Files.newByteChannel(open(p, Arrays.asList(options)), options));
    }

    public static SeekableByteChannel newByteChannel(Path p, Set<? extends OpenOption> options,
                                                     FileAttribute<?>... attrs) throws IOException {
        return PrivateFiles.opened(Files.newByteChannel(open(p, options), options, attrs));
    }

    public static InputStream newInputStream(Path p, OpenOption... options) throws IOException {
        return PrivateFiles.opened(Files.newInputStream(open(p, Arrays.asList(options)), options));
    }

    private static List<OpenOption> outputOptions(OpenOption[] options) {
        if (options.length == 0) {
            return Arrays.asList(StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING,
                    StandardOpenOption.WRITE);
        }
        List<OpenOption> all = new ArrayList<>(Arrays.asList(options));
        all.add(StandardOpenOption.WRITE);
        return all;
    }

    public static OutputStream newOutputStream(Path p, OpenOption... options) throws IOException {
        Path at = open(p, outputOptions(options));
        return pilot() ? PrivateFiles.opened(new RunFile(at, Files.newOutputStream(at, options)))
                : ReusedFile.create(at, options);
    }

    public static BufferedReader newBufferedReader(Path p, Charset cs) throws IOException {
        return Files.newBufferedReader(content(p), cs);
    }

    public static BufferedReader newBufferedReader(Path p) throws IOException {
        return newBufferedReader(p, StandardCharsets.UTF_8);
    }

    public static BufferedWriter newBufferedWriter(Path p, Charset cs, OpenOption... options) throws IOException {
        return Files.newBufferedWriter(open(p, outputOptions(options)), cs, options);
    }

    public static BufferedWriter newBufferedWriter(Path p, OpenOption... options) throws IOException {
        return newBufferedWriter(p, StandardCharsets.UTF_8, options);
    }

    public static byte[] readAllBytes(Path p) throws IOException {
        return Files.readAllBytes(content(p));
    }

    public static List<String> readAllLines(Path p, Charset cs) throws IOException {
        return Files.readAllLines(content(p), cs);
    }

    public static List<String> readAllLines(Path p) throws IOException {
        return Files.readAllLines(content(p));
    }

    public static Stream<String> lines(Path p, Charset cs) throws IOException {
        return Files.lines(content(p), cs);
    }

    public static Stream<String> lines(Path p) throws IOException {
        return Files.lines(content(p));
    }

    public static Path write(Path p, byte[] bytes, OpenOption... options) throws IOException {
        Files.write(open(p, outputOptions(options)), bytes, options);
        return p;
    }

    public static Path write(Path p, Iterable<? extends CharSequence> lines, Charset cs, OpenOption... options)
            throws IOException {
        Files.write(open(p, outputOptions(options)), lines, cs, options);
        return p;
    }

    // ---- attributes ----

    public static boolean exists(Path p, LinkOption... options) {
        return Files.exists(read(p), options);
    }

    public static boolean notExists(Path p, LinkOption... options) {
        return Files.notExists(read(p), options);
    }

    public static boolean isDirectory(Path p, LinkOption... options) {
        return Files.isDirectory(read(p), options);
    }

    public static boolean isRegularFile(Path p, LinkOption... options) {
        return Files.isRegularFile(read(p), options);
    }

    public static boolean isReadable(Path p) {
        return Files.isReadable(read(p));
    }

    public static boolean isWritable(Path p) {
        return Files.isWritable(read(p));
    }

    public static boolean isSameFile(Path a, Path b) throws IOException {
        return Files.isSameFile(read(a), read(b));
    }

    public static long size(Path p) throws IOException {
        return Files.size(content(p));
    }

    public static FileTime getLastModifiedTime(Path p, LinkOption... options) throws IOException {
        return Files.getLastModifiedTime(read(p), options);
    }

    public static Path setLastModifiedTime(Path p, FileTime time) throws IOException {
        ReusedFile.settle(p);
        if (!pilot()) {
            return Files.setLastModifiedTime(p, time);
        }
        if (!fs().exists(p)) {
            throw new NoSuchFileException(p.toString());
        }
        Files.setLastModifiedTime(fs().forWrite(p, true), time);
        return p;
    }

    public static <A extends BasicFileAttributes> A readAttributes(Path p, Class<A> type, LinkOption... options)
            throws IOException {
        return Files.readAttributes(content(p), type, options);
    }

    public static FileStore getFileStore(Path p) throws IOException {
        return Files.getFileStore(read(p));
    }

    /** Replacement for Path.toRealPath. */
    public static Path toRealPath(Path p, LinkOption... options) throws IOException {
        return pilot() ? fs().realPath(p, options) : p.toRealPath(options);
    }

    // ---- directories ----

    public static Path createDirectory(Path p, FileAttribute<?>... attrs) throws IOException {
        if (!pilot()) {
            return Files.createDirectory(p, attrs);
        }
        fs().createDirectory(p);
        return p;
    }

    public static Path createDirectories(Path p, FileAttribute<?>... attrs) throws IOException {
        if (!pilot()) {
            return Files.createDirectories(p, attrs);
        }
        fs().createDirectories(p);
        return p;
    }

    public static DirectoryStream<Path> newDirectoryStream(Path dir) throws IOException {
        return pilot() ? stream(fs().list(dir), e -> true) : Files.newDirectoryStream(dir);
    }

    public static DirectoryStream<Path> newDirectoryStream(Path dir, String glob) throws IOException {
        if (!pilot()) {
            return Files.newDirectoryStream(dir, glob);
        }
        PathMatcher m = FileSystems.getDefault().getPathMatcher("glob:" + glob);
        return stream(fs().list(dir), e -> m.matches(e.getFileName()));
    }

    public static DirectoryStream<Path> newDirectoryStream(Path dir, DirectoryStream.Filter<? super Path> filter)
            throws IOException {
        return pilot() ? stream(fs().list(dir), filter) : Files.newDirectoryStream(dir, filter);
    }

    private static DirectoryStream<Path> stream(List<Path> entries, DirectoryStream.Filter<? super Path> filter) {
        List<Path> accepted = new ArrayList<>();
        for (Path e : entries) {
            try {
                if (filter.accept(e)) {
                    accepted.add(e);
                }
            } catch (IOException x) {
                throw new DirectoryIteratorException(x);
            }
        }
        return new DirectoryStream<Path>() {
            @Override
            public Iterator<Path> iterator() {
                return accepted.iterator();
            }

            @Override
            public void close() {
            }
        };
    }

    public static Stream<Path> list(Path dir) throws IOException {
        return pilot() ? fs().list(dir).stream() : Files.list(dir);
    }

    public static Path walkFileTree(Path start, FileVisitor<? super Path> visitor) throws IOException {
        if (!pilot()) {
            ReusedFile.settleAll();
            return Files.walkFileTree(start, visitor);
        }
        visit(start, Integer.MAX_VALUE, visitor);
        return start;
    }

    public static Path walkFileTree(Path start, Set<FileVisitOption> options, int maxDepth,
                                    FileVisitor<? super Path> visitor) throws IOException {
        if (!pilot()) {
            ReusedFile.settleAll();
            return Files.walkFileTree(start, options, maxDepth, visitor);
        }
        visit(start, maxDepth, visitor);
        return start;
    }

    private static FileVisitResult visit(Path p, int depth, FileVisitor<? super Path> visitor) throws IOException {
        BasicFileAttributes attrs;
        try {
            attrs = Files.readAttributes(content(p), BasicFileAttributes.class);
        } catch (IOException e) {
            return visitor.visitFileFailed(p, e);
        }
        if (!attrs.isDirectory() || depth == 0) {
            return visitor.visitFile(p, attrs);
        }
        List<Path> children;
        try {
            children = fs().list(p);
        } catch (IOException e) {
            return visitor.visitFileFailed(p, e);
        }
        FileVisitResult r = visitor.preVisitDirectory(p, attrs);
        if (r != FileVisitResult.CONTINUE) {
            return r == FileVisitResult.SKIP_SUBTREE ? FileVisitResult.CONTINUE : r;
        }
        for (Path child : children) {
            r = visit(child, depth - 1, visitor);
            if (r == FileVisitResult.TERMINATE) {
                return r;
            }
            if (r == FileVisitResult.SKIP_SIBLINGS) {
                break;
            }
        }
        return visitor.postVisitDirectory(p, null);
    }

    // ---- modification ----

    public static Path createFile(Path p, FileAttribute<?>... attrs) throws IOException {
        if (!pilot()) {
            return Files.createFile(p, attrs);
        }
        open(p, Arrays.asList(StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE), attrs).close();
        return p;
    }

    private static FileChannel open(Path p, List<OpenOption> options, FileAttribute<?>... attrs) throws IOException {
        return FileChannel.open(open(p, options), new java.util.HashSet<>(options), attrs);
    }

    public static Path createTempFile(Path dir, String prefix, String suffix, FileAttribute<?>... attrs)
            throws IOException {
        if (!pilot()) {
            return Files.createTempFile(dir, prefix, suffix, attrs);
        }
        while (true) {
            Path p = dir.resolve((prefix == null ? "" : prefix)
                    + Long.toUnsignedString(java.util.concurrent.ThreadLocalRandom.current().nextLong())
                    + (suffix == null ? ".tmp" : suffix));
            try {
                return createFile(p, attrs);
            } catch (FileAlreadyExistsException e) {
                // the name exists, try another one
            }
        }
    }

    public static Path createLink(Path link, Path existing) throws IOException {
        if (!pilot()) {
            return Files.createLink(link, existing);
        }
        fs().link(link, existing);
        return link;
    }

    public static void delete(Path p) throws IOException {
        if (pilot()) {
            fs().delete(p);
        } else {
            Files.delete(p);
        }
    }

    public static boolean deleteIfExists(Path p) throws IOException {
        if (!pilot()) {
            return Files.deleteIfExists(p);
        }
        try {
            fs().delete(p);
            return true;
        } catch (NoSuchFileException e) {
            return false;
        }
    }

    public static Path move(Path source, Path target, CopyOption... options) throws IOException {
        if (!pilot()) {
            return Files.move(source, target, options);
        }
        List<CopyOption> o = Arrays.asList(options);
        fs().move(source, target,
                o.contains(StandardCopyOption.REPLACE_EXISTING) || o.contains(StandardCopyOption.ATOMIC_MOVE));
        return target;
    }

    public static Path copy(Path source, Path target, CopyOption... options) throws IOException {
        ReusedFile.settle(source);
        if (!pilot()) {
            return Files.copy(source, target, options);
        }
        if (Files.isDirectory(read(source))) {
            return createDirectory(target);
        }
        if (Arrays.asList(options).contains(StandardCopyOption.REPLACE_EXISTING)) {
            deleteIfExists(target);
        }
        fs().link(target, source);
        return target;
    }

    public static long copy(InputStream in, Path target, CopyOption... options) throws IOException {
        if (!pilot() && !WrittenFiles.has(target.getFileName())) {
            return Files.copy(in, target, options);
        }
        if (Arrays.asList(options).contains(StandardCopyOption.REPLACE_EXISTING)) {
            deleteIfExists(target);
        } else if (pilot() && fs().exists(target)) {
            throw new FileAlreadyExistsException(target.toString());
        }
        if (pilot()) {
            return Files.copy(in, fs().forWrite(target, false), options);
        }
        long n = 0;
        try (OutputStream out = ReusedFile.create(target, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)) {
            byte[] b = new byte[1 << 16];
            for (int r; (r = in.read(b)) >= 0; n += r) {
                out.write(b, 0, r);
            }
        }
        return n;
    }

    public static long copy(Path source, OutputStream out) throws IOException {
        return Files.copy(content(source), out);
    }

    static List<Path> children(Path dir) {
        try {
            return fs().list(dir);
        } catch (IOException e) {
            return Collections.emptyList();
        }
    }
}
