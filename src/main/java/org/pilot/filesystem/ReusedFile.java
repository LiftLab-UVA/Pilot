package org.pilot.filesystem;

import org.pilot.State;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.LinkOption;
import java.nio.file.OpenOption;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A new file of production for which a pilot run has written a file with the same name. While both
 * have the same content, the data that production writes is compared instead of written. If the
 * content is the same until the end, the file of the run is moved to the place of the new one. At
 * the first difference, the equal part is copied, and the rest is written normally.
 *
 * The content of the file therefore does not depend on the pilot run, but the data does not have to
 * be written again. The new file is empty until it is complete. If it is opened or its size is read
 * through the hooks before that, the comparison ends and the real content is written first, see
 * settle(Path).
 *
 * If production skips the method that writes the file, see {@link org.pilot.CallResult}, the file of
 * the run is used without a comparison, see complete().
 */
public final class ReusedFile extends OutputStream {
    private static final Logger LOG = LoggerFactory.getLogger(ReusedFile.class);
    private static final sun.misc.Unsafe UNSAFE = State.unsafe();
    private static final long BYTES = sun.misc.Unsafe.ARRAY_BYTE_BASE_OFFSET;
    private static final int BUFFER = 1 << 18;
    /** Another file of a run is only tried if the difference is found within this number of bytes. */
    private static final long RETRY_BYTES = 1 << 20;

    /** Files that production is writing, by the identity of the file, which is still empty. */
    private static final Map<Object, ReusedFile> PENDING = new ConcurrentHashMap<>();

    private final Path path;
    private final OutputStream out;
    private final Map<String, Object> created;

    private final List<Path> tried = new ArrayList<>();
    private Path source;
    private RandomAccessFile in;
    private long size;
    private FileTime modified;
    private final byte[] buffer = new byte[BUFFER];
    private long bufferStart;
    private int bufferLength;

    /** Number of bytes that are equal, and not yet written. */
    private long equal;
    private boolean settled;
    private boolean closed;
    private IOException failure;

    /** Whether the file of the run is the result, because the method that writes it was skipped. */
    private boolean completed;
    /** What production writes after the skipped method. It is compared with the end of the file. */
    private final ByteArrayOutputStream tail = new ByteArrayOutputStream();

    private ReusedFile(Path path, OutputStream out, Map<String, Object> created) {
        this.path = path;
        this.out = out;
        this.created = created;
    }

    // ---- creation ----

    /** Files.newOutputStream in production. */
    static OutputStream create(Path p, OpenOption... options) throws IOException {
        boolean candidate = startsEmpty(options) && isCandidate(p);
        OutputStream out = Files.newOutputStream(p, options);
        return candidate ? start(p, out) : out;
    }

    static boolean isCandidate(Path p) {
        return WrittenFiles.has(p.getFileName()) && !Files.exists(p, LinkOption.NOFOLLOW_LINKS);
    }

    private static boolean startsEmpty(OpenOption[] options) {
        for (OpenOption o : options) {
            if (o != StandardOpenOption.CREATE && o != StandardOpenOption.CREATE_NEW && o != StandardOpenOption.WRITE
                    && o != StandardOpenOption.TRUNCATE_EXISTING) {
                return false;
            }
        }
        return true;
    }

    /** @return the stream to write to: out, unless a pilot run has written a file with this name */
    static OutputStream start(Path p, OutputStream out) {
        try {
            Path abs = p.toAbsolutePath();
            ReusedFile f = new ReusedFile(abs, out, attributes(abs));
            if (f.next()) {
                PENDING.put(f.created.get("fileKey"), f);
                return f;
            }
        } catch (IOException | RuntimeException e) {
            LOG.debug("Cannot reuse a file of a pilot run for {}", p, e);
        }
        return out;
    }

    private static Map<String, Object> attributes(Path p) throws IOException {
        return Files.readAttributes(p, "unix:fileKey,size,mode,uid,gid,dev,nlink,lastModifiedTime",
                LinkOption.NOFOLLOW_LINKS);
    }

    // ---- skipped methods ----

    /** Identifies the content of a file while the machine is running. */
    public static final class Version implements Serializable {
        private static final long serialVersionUID = 1;

        private final String file;
        private final long size;
        private final long modified;
        /** The boot of the machine. After a crash, the file may lack data that was not yet on the disk. */
        private final String boot;

        private Version(Map<String, Object> attributes) throws IOException {
            file = attributes.get("fileKey").toString();
            size = (Long) attributes.get("size");
            modified = ((FileTime) attributes.get("lastModifiedTime")).to(java.util.concurrent.TimeUnit.NANOSECONDS);
            boot = new String(Files.readAllBytes(Paths.get("/proc/sys/kernel/random/boot_id")),
                    StandardCharsets.US_ASCII);
        }

        static Version of(Path p) throws IOException {
            return new Version(attributes(p));
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Version && file.equals(((Version) o).file) && size == ((Version) o).size
                    && modified == ((Version) o).modified && boot.equals(((Version) o).boot);
        }

        @Override
        public int hashCode() {
            return file.hashCode();
        }
    }

    /**
     * Uses a file of a run as the content of the file with the same name that production has opened, and
     * has not written to.
     *
     * @return false if there is no such file, or the file of the run has changed
     */
    public static boolean complete(Version v) {
        for (ReusedFile f : PENDING.values()) {
            if (f.isCompletedBy(v)) {
                return true;
            }
        }
        return false;
    }

    private synchronized boolean isCompletedBy(Version v) {
        try {
            if (settled || closed || completed || equal > 0 || size != v.size || !v.equals(Version.of(source))
                    || WrittenFiles.isOpenForWriting(source)) {
                return false;
            }
        } catch (IOException | RuntimeException e) {
            LOG.debug("Cannot use {}", source, e);
            return false;
        }
        completed = true;
        equal = size;
        return true;
    }

    private void checkTail() throws IOException {
        byte[] end = new byte[tail.size()];
        if (end.length > 0) {
            try (RandomAccessFile f = new RandomAccessFile((settled ? path : source).toFile(), "r")) {
                f.seek(Math.max(0, f.length() - end.length));
                f.readFully(end);
            }
            if (!Arrays.equals(end, tail.toByteArray())) {
                throw new IOException(path + " differs from the file of the pilot run");
            }
        }
    }

    // ---- comparison ----

    /** Opens the next file of a run that begins with the bytes that are equal so far. */
    private boolean next() throws IOException {
        RandomAccessFile before = in;
        try {
            for (Path p; (p = WrittenFiles.take(path.getFileName(), tried)) != null; ) {
                tried.add(p);
                if (open(p) && (before == null || beginsLike(before))) {
                    if (before != null) {
                        before.close();
                    }
                    return true;
                }
                if (in != null && in != before) {
                    in.close();
                }
                WrittenFiles.giveBack(p);
            }
        } catch (IOException e) {
            LOG.debug("Cannot read a file of a pilot run", e);
        }
        in = before;
        source = null;
        return false;
    }

    private boolean open(Path p) throws IOException {
        Map<String, Object> a = attributes(p);
        if (!a.get("dev").equals(created.get("dev")) || !a.get("uid").equals(created.get("uid"))
                || !a.get("gid").equals(created.get("gid")) || !a.get("nlink").equals(1)) {
            return false;
        }
        in = new RandomAccessFile(p.toFile(), "r");
        source = p;
        size = (Long) a.get("size");
        modified = (FileTime) a.get("lastModifiedTime");
        bufferStart = 0;
        bufferLength = 0;
        return true;
    }

    private boolean beginsLike(RandomAccessFile other) throws IOException {
        byte[] b = new byte[(int) equal]; // at most RETRY_BYTES
        other.seek(0);
        other.readFully(b);
        return sameAt(0, b, 0, b.length);
    }

    private boolean sameAt(long position, byte[] b, int off, int len) throws IOException {
        if (position + len > size) {
            return false;
        }
        for (int done = 0; done < len; ) {
            long at = position + done;
            if (at < bufferStart || at >= bufferStart + bufferLength) {
                in.seek(at);
                bufferStart = at;
                bufferLength = Math.max(0, in.read(buffer));
                if (bufferLength == 0) {
                    return false;
                }
            }
            int from = (int) (at - bufferStart);
            int n = Math.min(len - done, bufferLength - from);
            if (!same(buffer, from, b, off + done, n)) {
                return false;
            }
            done += n;
        }
        return true;
    }

    /** JDK 8 only has a fast comparison for whole arrays. The caller has checked the bounds. */
    private static boolean same(byte[] a, int i, byte[] b, int j, int n) {
        int k = 0;
        for (; k <= n - 8; k += 8) {
            if (UNSAFE.getLong(a, BYTES + i + k) != UNSAFE.getLong(b, BYTES + j + k)) {
                return false;
            }
        }
        for (; k < n; k++) {
            if (a[i + k] != b[j + k]) {
                return false;
            }
        }
        return true;
    }

    private boolean matches(byte[] b, int off, int len) {
        try {
            while (!sameAt(equal, b, off, len)) {
                Path rejected = source;
                if (equal > RETRY_BYTES || !next()) {
                    source = rejected;
                    return false;
                }
                WrittenFiles.giveBack(rejected);
            }
            return true;
        } catch (IOException e) {
            LOG.debug("Cannot read a file of a pilot run", e);
            return false;
        }
    }

    // ---- the stream ----

    @Override
    public void write(int b) throws IOException {
        write(new byte[]{(byte) b}, 0, 1);
    }

    @Override
    public synchronized void write(byte[] b, int off, int len) throws IOException {
        if (off < 0 || len < 0 || len > b.length - off) {
            throw new IndexOutOfBoundsException();
        }
        if (completed) {
            if (closed || tail.size() + len > BUFFER) {
                throw new IOException("unexpected data for " + path);
            }
            tail.write(b, off, len);
            return;
        }
        if (!settled && !closed) {
            // The channel of a real file is closed if its thread is interrupted.
            if (!Thread.currentThread().isInterrupted() && matches(b, off, len)) {
                equal += len;
                return;
            }
            settle();
        }
        check();
        out.write(b, off, len);
    }

    @Override
    public synchronized void flush() throws IOException {
        check();
        out.flush();
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        if (completed) {
            try {
                checkTail();
            } catch (IOException e) {
                failure = e;
            }
        }
        if (!settled) {
            if (equal == size && takeOver()) {
                settled = true;
                release();
            } else {
                settle();
            }
        }
        closed = true;
        out.close();
        check();
    }

    private void check() throws IOException {
        if (failure != null) {
            throw new IOException("cannot write " + path, failure);
        }
    }

    // ---- the end of the comparison ----

    /** Moves the file of the run to the place of the empty one, unless one of them was changed. */
    private boolean takeOver() {
        try {
            Map<String, Object> mine = attributes(path);
            Map<String, Object> theirs = attributes(source);
            if (!mine.get("fileKey").equals(created.get("fileKey")) || !mine.get("size").equals(0L)
                    || !mine.get("nlink").equals(1) || !theirs.get("nlink").equals(1)
                    || !theirs.get("size").equals(size) || !theirs.get("lastModifiedTime").equals(modified)
                    || WrittenFiles.isOpenForWriting(source)) {
                return false;
            }
            if (!mine.get("mode").equals(theirs.get("mode"))) {
                Files.setPosixFilePermissions(source, Files.getPosixFilePermissions(path));
            }
            Files.setLastModifiedTime(source, FileTime.fromMillis(System.currentTimeMillis()));
            Files.move(source, path, StandardCopyOption.ATOMIC_MOVE);
            LOG.debug("{} is the file that a pilot run has written ({} bytes)", path, size);
            return true;
        } catch (IOException | RuntimeException e) {
            LOG.info("Cannot take over a file of a pilot run: {}", e.toString());
            return false;
        }
    }

    /** Writes the data of production so far. From now on this is an ordinary stream. */
    private synchronized void settle() {
        if (settled || closed) {
            return;
        }
        settled = true;
        try {
            in.seek(0);
            for (long left = equal; left > 0; ) {
                int n = in.read(buffer, 0, (int) Math.min(left, buffer.length));
                if (n < 0) {
                    throw new IOException(source + " has become shorter");
                }
                out.write(buffer, 0, n);
                left -= n;
            }
        } catch (IOException e) {
            failure = e; // reported at the next write
        } finally {
            release();
            WrittenFiles.giveBack(source);
        }
    }

    private void release() {
        PENDING.remove(created.get("fileKey"));
        try {
            in.close();
        } catch (IOException e) {
            LOG.debug("Cannot close {}", source, e);
        }
    }

    /** The underlying stream, for a pilot run that copies this object. */
    public OutputStream settled() {
        settle();
        return out;
    }

    /** Ends the comparison for p, because its content is about to be used. */
    static Path settle(Path p) {
        if (p != null && !PENDING.isEmpty()) {
            try {
                ReusedFile f = PENDING.get(Files.readAttributes(p, java.nio.file.attribute.BasicFileAttributes.class)
                        .fileKey());
                if (f != null) {
                    f.settle();
                }
            } catch (IOException e) {
                // the file does not exist
            }
        }
        return p;
    }

    public static File settle(File f) {
        if (f != null && !PENDING.isEmpty()) {
            settle(f.toPath());
        }
        return f;
    }

    static void settleAll() {
        PENDING.values().forEach(ReusedFile::settle);
    }
}
