package org.pilot.filesystem;

import org.pilot.PilotUtil;
import org.pilot.State;
import org.pilot.concurrency.PilotRuns;
import org.pilot.concurrency.ThreadManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.FileDescriptor;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

/**
 * Opens files that production has open a second time for a pilot run: at the same position, and on
 * the private copy of the file if production can write to it.
 *
 * A run never uses the channel of production, not even to read its position, because the JDK closes
 * a channel when a thread is interrupted while using it.
 */
public final class PrivateFiles {
    private static final Logger LOG = LoggerFactory.getLogger(PrivateFiles.class);
    /** By run. Channels have no finalizer, so they are closed at the end of the run. */
    private static final Map<Integer, Queue<Closeable>> OPENED = new ConcurrentHashMap<>();

    static {
        ThreadManager.onCleanup(id -> {
            Queue<Closeable> opened = OPENED.remove(id);
            for (Closeable c; opened != null && (c = opened.poll()) != null; ) {
                try {
                    c.close();
                } catch (IOException e) {
                    LOG.debug("Cannot close a file of pilot run {}", id, e);
                }
            }
        });
    }

    private PrivateFiles() {
    }

    /** Closes a file at the end of the run that has opened it, if the run does not do that itself. */
    public static <T extends Closeable> T opened(T c) throws IOException {
        int id = PilotUtil.getPilotID();
        if (id == 0) {
            return c;
        }
        OPENED.computeIfAbsent(id, k -> new ConcurrentLinkedQueue<>()).add(c);
        if (PilotRuns.isAborted(id)) {
            c.close(); // the files of the run may have been closed already
        }
        return State.own(c);
    }

    /** For new RandomAccessFile(...), after the constructor. */
    public static void created(RandomAccessFile f) throws IOException {
        opened(f);
    }

    public static FileInputStream copy(FileInputStream in) throws IOException {
        FileDescriptor fd = in.getFD();
        if (!fd.valid() || fd == FileDescriptor.in) {
            return in;
        }
        FileInputStream n = opened(new FileInputStream(readable(path(FileInputStream.class, in), fd).toFile()));
        n.getChannel().position(position(fd));
        return n;
    }

    public static FileOutputStream copy(FileOutputStream out) throws IOException {
        FileDescriptor fd = ReusedFileStream.settle(out).getFD();
        if (!fd.valid() || fd == FileDescriptor.out || fd == FileDescriptor.err) {
            return out;
        }
        FileOutputStream n = opened(new FileOutputStream(writable(path(FileOutputStream.class, out), fd).toFile(), true));
        n.getChannel().position(position(fd));
        return n;
    }

    public static RandomAccessFile copy(RandomAccessFile f) throws IOException {
        FileDescriptor fd = f.getFD();
        if (!fd.valid()) {
            return f;
        }
        String path = path(RandomAccessFile.class, f);
        boolean write = value(RandomAccessFile.class, "rw", f);
        RandomAccessFile n = opened(new RandomAccessFile((write ? writable(path, fd) : readable(path, fd)).toFile(),
                write ? "rw" : "r"));
        n.seek(position(fd));
        return n;
    }

    public static FileChannel copy(FileChannel c) throws IOException {
        if (!c.isOpen()) {
            return c;
        }
        Class<?> type = CHANNEL;
        FileDescriptor fd = value(type, "fd", c);
        String path = path(type, c);
        boolean write = value(type, "writable", c);
        boolean read = value(type, "readable", c);
        FileChannel n = opened(!write ? FileChannel.open(readable(path, fd), StandardOpenOption.READ)
                : read ? FileChannel.open(writable(path, fd), StandardOpenOption.READ, StandardOpenOption.WRITE)
                : FileChannel.open(writable(path, fd), StandardOpenOption.WRITE));
        n.position(PrivateFiles.<Boolean>value(type, "append", c) ? n.size() : position(fd));
        return n;
    }

    /** The object that a channel was obtained from, such as a RandomAccessFile, or null. */
    public static Object parent(FileChannel c) {
        return CHANNEL.isInstance(c) ? value(CHANNEL, "parent", c) : null;
    }

    private static Path readable(String path, FileDescriptor fd) throws IOException {
        if (path != null) {
            Path p = ShadowFileSystem.current().forRead(Paths.get(path));
            if (Files.exists(p)) {
                return p;
            }
        }
        return link(fd); // deleted since it was opened
    }

    private static Path writable(String path, FileDescriptor fd) throws IOException {
        Path p = path == null ? Files.readSymbolicLink(link(fd)) : Paths.get(path);
        if (!ShadowFileSystem.current().exists(p)) {
            throw new IOException("cannot give a pilot run its own copy of " + p + ", which has been deleted");
        }
        return ShadowFileSystem.current().forWrite(p, true);
    }

    /** The path of the open file itself on Linux. */
    private static Path link(FileDescriptor fd) {
        return Paths.get("/proc/self/fd/" + PrivateFiles.<Integer>value(FileDescriptor.class, "fd", fd));
    }

    private static String path(Class<?> type, Object file) {
        return value(type, "path", file);
    }

    // ---- internals of JDK 8 ----

    @SuppressWarnings("unchecked")
    private static <T> T value(Class<?> type, String field, Object o) {
        try {
            Field f = type.getDeclaredField(field);
            f.setAccessible(true);
            return (T) f.get(o);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException("The pilot runtime needs JDK 8", e);
        }
    }

    private static final Class<?> CHANNEL = type("sun.nio.ch.FileChannelImpl");
    private static final Method SEEK = seek();

    private static Class<?> type(String name) {
        try {
            return Class.forName(name);
        } catch (ClassNotFoundException e) {
            throw new IllegalStateException("The pilot runtime needs JDK 8", e);
        }
    }

    /** The native method behind FileChannel.position(), which has moved between updates of JDK 8. */
    private static Method seek() {
        for (String[] m : new String[][]{{"sun.nio.ch.FileDispatcherImpl", "seek0"},
                {"sun.nio.ch.FileChannelImpl", "position0"}}) {
            try {
                Method seek = Class.forName(m[0]).getDeclaredMethod(m[1], FileDescriptor.class, long.class);
                seek.setAccessible(true);
                return seek;
            } catch (ReflectiveOperationException e) {
                // the name in other updates
            }
        }
        throw new IllegalStateException("The pilot runtime needs JDK 8");
    }

    private static long position(FileDescriptor fd) throws IOException {
        try {
            Object self = null;
            if (!java.lang.reflect.Modifier.isStatic(SEEK.getModifiers())) {
                self = State.allocate(SEEK.getDeclaringClass());
            }
            return (Long) SEEK.invoke(self, fd, -1L);
        } catch (InvocationTargetException e) {
            throw new IOException(e.getCause());
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }
}
