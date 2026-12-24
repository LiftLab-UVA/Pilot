package org.pilot;

import io.opentelemetry.context.Context;
import org.pilot.concurrency.Background;
import org.pilot.concurrency.QueueWaiters;
import org.pilot.filesystem.PilotFileLock;
import org.pilot.filesystem.PrivateFiles;
import org.pilot.filesystem.ReusedFile;
import org.pilot.hooks.PilotExecutors;

import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.RandomAccessFile;
import java.io.Reader;
import java.io.Writer;
import java.lang.ref.Reference;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.lang.reflect.Array;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.AbstractQueuedSynchronizer;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Copies of objects that have no shadow fields: those of the Java library and of the libraries
 * listed in copied_types, with everything that they refer to.
 *
 * A class of the Java library that is neither known to be immutable nor supported here ends the run
 * with an error, because sharing the object would allow the run to change production.
 */
final class LibraryCopy {
    private LibraryCopy() {
    }

    static boolean isImmutable(Object o) {
        Class<?> c = o.getClass();
        return o instanceof String || o instanceof Number && c.getName().startsWith("java.lang.")
                || o instanceof Class || o instanceof Enum || c == Object.class || c == Boolean.class
                || c == Character.class;
    }

    /**
     * Whether all fields of the objects of a class have shadows: application classes that inherit only
     * from application classes, except for collections.
     */
    private static final ClassValue<Boolean> HAS_ONLY_FIELDS_WITH_SHADOWS = new ClassValue<Boolean>() {
        @Override
        protected Boolean computeValue(Class<?> c) {
            if (c.isArray() || Collection.class.isAssignableFrom(c) || Map.class.isAssignableFrom(c)
                    || c.getName().contains("$$Lambda$")) {
                return false;
            }
            for (Class<?> k = c; k != Object.class; k = k.getSuperclass()) {
                if (k == null || k.getName().startsWith("java.") || k.getName().startsWith("sun.")
                        || k.getName().startsWith("org.pilot.") || !LibraryTypes.isInstrumented(k)) {
                    return false;
                }
            }
            return c != Object.class;
        }
    };

    /** The copy of o, whose content may still be missing, see CopySession; or o if it may be shared. */
    static Object copy(Object o, CopySession s) throws Exception {
        if (o == null || isImmutable(o) || HAS_ONLY_FIELDS_WITH_SHADOWS.get(o.getClass())) {
            return o;
        }
        Object known = s.get(o);
        if (known != null) {
            return known;
        }
        if (State.isOwned(o)) {
            return o;
        }
        Class<?> c = o.getClass();
        Object fresh = c.isArray() ? copyArray(o, s)
                : o instanceof Collection || o instanceof Map ? CollectionCopy.copy(o, c, s)
                : copyObject(o, c, s);
        if (fresh != o && s.get(o) == null) {
            s.put(o, fresh);
        }
        return fresh;
    }

    private static Object copyArray(Object a, CopySession s) {
        int n = Array.getLength(a);
        Object b = Array.newInstance(a.getClass().getComponentType(), n);
        System.arraycopy(a, 0, b, 0, n);
        s.put(a, b);
        if (b instanceof Object[]) {
            s.later(() -> {
                Object[] elements = (Object[]) b;
                for (int i = 0; i < n; i++) {
                    elements[i] = copy(elements[i], s);
                }
            });
        }
        return b;
    }

    // ---- what is not a collection ----

    private static Object copyObject(Object o, Class<?> c, CopySession s) throws Exception {
        String name = c.getName();
        if (o instanceof ReusedFile) {
            return copy(((ReusedFile) o).settled(), s);
        }
        if (o instanceof FileOutputStream && name.startsWith("org.pilot.")) {
            return PrivateFiles.copy((FileOutputStream) o);
        }
        if (name.contains("$$Lambda$")) {
            return copyLambda(o, s);
        }
        if (!name.startsWith("java.") && !name.startsWith("sun.")) {
            return copyByKind(o, c, s);
        }
        Object n = copyStream(o, c, s);
        if (n == null) {
            n = copyOther(o, c, s);
        }
        if (n != null) {
            return n;
        }
        if (isCopiedByFields(name)) {
            return s.copyFields(o);
        }
        if (isHarmless(o, name) || LibraryTypes.of(c) == LibraryTypes.Kind.SHARED) {
            return State.shared(o);
        }
        throw new State.NotIsolated(c);
    }

    static Object copyByKind(Object o, Class<?> c, CopySession s) throws Exception {
        if (o instanceof ThreadLocal || o instanceof FileChannel || o instanceof FileLock
                || o instanceof java.text.Format) {
            Object n = copyStream(o, c, s); // subclasses in the application
            return n != null ? n : copyOther(o, c, s);
        }
        switch (LibraryTypes.of(c)) {
            case INSTRUMENTED:
                return copyInherited(o, c, s);
            case COPIED:
                return o instanceof Reference ? copyReference((Reference<?>) o, s) : s.copyFields(o);
            case SHARED:
                return State.shared(o);
            default:
                return o instanceof javax.crypto.Mac ? publicClone(o) : State.shared(o);
        }
    }

    /**
     * An object of the target system has shadows for its own fields, but not for those that it
     * inherits from a class like FilterOutputStream, AtomicLong or WeakReference.
     */
    private static Object copyInherited(Object o, Class<?> c, CopySession s) throws Exception {
        if (o instanceof Reference) {
            return copyReference((Reference<?>) o, s);
        }
        if (!INHERITS_STATE.get(c)) {
            Class<?> library = c;
            while (!library.getName().startsWith("java.")) {
                library = library.getSuperclass();
            }
            if (library == Object.class || STATELESS.contains(library) || isHarmless(o, library.getName())) {
                return o;
            }
            throw new State.NotIsolated(c);
        }
        return o instanceof Cloneable ? publicClone(o) : s.copyFields(o);
    }

    /** The captured variables of a lambda are in fields without shadows. */
    private static Object copyLambda(Object o, CopySession s) throws Exception {
        for (Field f : CopySession.fields(o.getClass())) {
            if (!f.getType().isPrimitive()) {
                Object v = CopySession.getRaw(o, f);
                if (copy(v, s) != v) {
                    return s.copyFields(o);
                }
            }
        }
        return o; // the same object, so that it is still found in a list of listeners
    }

    /**
     * The copy is a separate reference object, which the garbage collector reports to the queue of the
     * run. The internal links between references are not copied.
     */
    private static Object copyReference(Reference<?> o, CopySession s) throws Exception {
        Object n = s.put(o, UNSAFE.allocateInstance(o.getClass()));
        Object referent = o.get(); // strong reference until the copy is complete
        for (Field f : CopySession.fields(o.getClass())) {
            if (f.getDeclaringClass() == Reference.class) {
                if (f.getName().equals("referent")) {
                    CopySession.set(n, f, copy(referent, s));
                } else if (f.getName().equals("queue")) {
                    CopySession.set(n, f, copy(CopySession.getRaw(o, f), s));
                }
            } else {
                s.later(() -> s.copyField(o, n, f));
            }
        }
        return n;
    }

    /** Files, streams and buffers. */
    private static Object copyStream(Object o, Class<?> c, CopySession s) throws Exception {
        if (o instanceof ByteBuffer) {
            return copyBuffer((ByteBuffer) o, c, s);
        }
        if (o instanceof FileChannel) {
            // The channel of a stream shares file and position with it, so the copies have to do so as well.
            Object stream = PrivateFiles.parent((FileChannel) o);
            if (stream != null) {
                Object n = copy(stream, s);
                return n == stream ? o : n instanceof RandomAccessFile ? ((RandomAccessFile) n).getChannel()
                        : n instanceof FileOutputStream ? ((FileOutputStream) n).getChannel()
                        : ((FileInputStream) n).getChannel();
            }
            return PrivateFiles.copy((FileChannel) o);
        }
        if (o instanceof FileLock) {
            FileLock l = (FileLock) o;
            return new PilotFileLock((FileChannel) copy(l.channel(), s), l.position(), l.size(), l.isShared());
        }
        if (c == FileOutputStream.class) {
            return PrivateFiles.copy((FileOutputStream) o);
        }
        if (c == RandomAccessFile.class) {
            return PrivateFiles.copy((RandomAccessFile) o);
        }
        if (c == FileInputStream.class) {
            return PrivateFiles.copy((FileInputStream) o);
        }
        return null;
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static Object copyOther(Object o, Class<?> c, CopySession s) throws Exception {
        if (c == StringBuilder.class) {
            return new StringBuilder((StringBuilder) o);
        }
        if (c == StringBuffer.class) {
            return new StringBuffer((StringBuffer) o);
        }
        if (o instanceof ThreadLocal) {
            return o instanceof InheritableThreadLocal ? new ShadowInheritableThreadLocal<>((ThreadLocal<Object>) o)
                    : new ShadowThreadLocal<>((ThreadLocal<Object>) o);
        }
        if (o instanceof BitSet || o instanceof Date || o instanceof Calendar || o instanceof java.text.Format
                || o instanceof java.text.Collator
                || o instanceof MessageDigest) {
            return publicClone(o);
        }
        if (c == ReferenceQueue.class) {
            return new ReferenceQueue<>();
        }
        if (o instanceof Reference) {
            return copyReference((Reference<?>) o, s);
        }
        if (c == AbstractMap.SimpleEntry.class || c == AbstractMap.SimpleImmutableEntry.class) {
            return s.copyFields(o);
        }
        if (o instanceof Map.Entry) {
            Map.Entry e = (Map.Entry) o; // the map of the entry cannot be determined, so the copy is independent
            return new AbstractMap.SimpleEntry(copy(e.getKey(), s), copy(e.getValue(), s));
        }
        if ((o instanceof Iterator || o instanceof Enumeration) && !isCopiedByFields(c.getName())) {
            return CollectionCopy.copyIterator(o, c, s);
        }
        if (c == CompletableFuture.class) {
            return copyFuture((CompletableFuture<Object>) o, s);
        }
        if (c == ExecutorCompletionService.class) {
            Field e = c.getDeclaredField("executor");
            e.setAccessible(true); // results of production stay in the original
            return new ExecutorCompletionService<>(PilotExecutors.forCompletionService((Executor) e.get(o)));
        }
        return null;
    }

    /** The copy is completed when production completes the original, but not the other way round. */
    private static CompletableFuture<Object> copyFuture(CompletableFuture<Object> f, CopySession s) throws Exception {
        CompletableFuture<Object> n = new CompletableFuture<>();
        QueueWaiters.copied(f, n);
        if (f.isDone() && !f.isCompletedExceptionally()) {
            n.complete(copy(f.join(), s));
            return n;
        }
        Context ctx = Context.current();
        f.whenComplete((v, t) -> Background.run(ctx.wrap(() -> { // in the background, to not delay production
            if (t != null) {
                n.completeExceptionally(t);
            } else {
                n.complete(State.copy(v));
            }
        })));
        return n;
    }

    /**
     * Classes of the Java library that are immutable, or that a run may share because the hooks
     * isolate their use.
     */
    private static final String[] HARMLESS = {
            "java.lang.", "java.math.", "java.time.", "java.security.", "java.nio.charset.", "java.nio.file.",
            "java.net.URI", "java.net.URL", "java.net.Inet", "java.net.Proxy", "java.io.File", "java.util.regex.",
            "java.util.function.", "java.util.Locale", "java.util.UUID", "java.util.Currency",
            "java.util.Collections$", "java.util.Comparator", "java.util.ResourceBundle", "java.util.ServiceLoader",
            "java.util.Base64", "java.util.logging.", "java.util.Timer", "java.util.concurrent.locks.Reentrant",
            "java.util.concurrent.locks.AbstractQueued", "java.util.concurrent.locks.LockSupport",
            "java.util.concurrent.TimeUnit", "java.util.concurrent.CountDownLatch",
            "java.util.concurrent.FutureTask", "java.util.concurrent.Executors",
            "java.util.concurrent.ThreadPoolExecutor", "java.util.concurrent.ScheduledThreadPoolExecutor",
            "java.util.concurrent.ForkJoin", "java.util.concurrent.ThreadLocalRandom",
            "java.util.concurrent.atomic.AtomicReferenceFieldUpdater",
            "java.util.concurrent.atomic.AtomicIntegerFieldUpdater",
            "java.util.concurrent.atomic.AtomicLongFieldUpdater",
            "sun.util.", "sun.nio.fs.", "sun.nio.cs.", "sun.security.", "sun.reflect.", "sun.misc.Launcher"};

    /**
     * Classes with these prefixes that cannot be shared, because a run would consume events or end work
     * of production.
     */
    private static final String[] NOT_HARMLESS = {"java.lang.Process", "java.lang.UNIXProcess",
            "java.security.Signature", "sun.nio.fs.UnixDirectoryStream", "sun.nio.fs.LinuxWatch",
            "sun.nio.fs.AbstractWatch", "sun.nio.fs.PollingWatch"};

    private static boolean isHarmless(Object o, String name) {
        return !startsWith(NOT_HARMLESS, name) && (o instanceof Throwable || o instanceof ClassLoader || o instanceof Executor || o instanceof ThreadFactory || o instanceof TimeZone
                || o instanceof Comparator || o instanceof java.lang.reflect.InvocationHandler
                || startsWith(HARMLESS, name));
    }

    private static boolean startsWith(String[] prefixes, String name) {
        for (String p : prefixes) {
            if (name.startsWith(p)) {
                return true;
            }
        }
        return false;
    }

    // ---- field by field ----

    /** Streams made of a buffer and another stream, checksums, and other plain state. */
    private static final String[] BY_FIELDS = {
            "java.io.Filter", "java.io.Buffered", "java.io.Data", "java.io.Pushback", "java.io.ByteArray",
            "java.io.CharArray", "java.io.FileReader", "java.io.FileWriter", "java.io.StringReader", "java.io.StringWriter", "java.io.Print",
            "java.io.InputStreamReader", "java.io.OutputStreamWriter", "java.io.LineNumber",
            "java.io.SequenceInputStream", "java.nio.channels.Channels$", "java.nio.Heap", "java.nio.ByteBufferAs",
            "java.util.zip.Checked", "java.util.zip.CRC32", "java.util.zip.Adler32",
            "java.util.concurrent.atomic.", "java.util.concurrent.Semaphore", "java.util.concurrent.Phaser",
            "java.util.AbstractMap$Simple", "java.util.Random", "java.util.StringTokenizer",
            "java.util.Scanner", "java.util.regex.Matcher", "java.util.Optional", "sun.misc.LRUCache",
            "java.util.StringJoiner", "java.text.ParsePosition", "java.util.Observable", "sun.nio.ch.ChannelInputStream",
            "sun.nio.cs.StreamEncoder", "sun.nio.cs.StreamDecoder"};

    static boolean isCopiedByFields(String name) {
        return startsWith(BY_FIELDS, name) && !name.contains("FieldUpdater") || name.startsWith("sun.nio.cs.")
                && (name.endsWith("$Encoder") || name.endsWith("$Decoder"));
    }

    /**
     * Superclasses that leave the state to their subclasses, for streams and collections. An AbstractMap
     * has fields for its views, which only refer to the map.
     */
    private static final Set<Class<?>> STATELESS = new HashSet<>(Arrays.asList(
            InputStream.class, OutputStream.class, Reader.class, Writer.class,
            AbstractCollection.class, AbstractSet.class, AbstractQueue.class, AbstractMap.class));

    private static final ClassValue<Boolean> INHERITS_STATE = new ClassValue<Boolean>() {
        @Override
        protected Boolean computeValue(Class<?> c) {
            while (c != null && !c.getName().startsWith("java.")) {
                if (LibraryTypes.of(c) == LibraryTypes.Kind.COPIED) {
                    return true;
                }
                c = c.getSuperclass();
            }
            return c != null && (isCopiedByFields(c.getName()) || c == BitSet.class || c == Date.class
                    // These fields count modifications.
                    || c == AbstractList.class || c == AbstractSequentialList.class);
        }
    };

    /** Whether the fields that a class declares have shadows. */
    static boolean hasShadows(Class<?> c) {
        return !c.getName().contains("$$Lambda$") && !c.getName().startsWith("java.")
                && LibraryTypes.isInstrumented(c);
    }

    /** For a field of an object that is copied field by field. */
    static Object copyFieldValue(Object v, Field f, CopySession s) throws Exception {
        if (v != null && v.getClass() == ReentrantLock.class) {
            if (((ReentrantLock) v).isLocked()) {
                throw CopySession.inUse();
            }
            return new ReentrantLock();
        }
        // Waiting threads of production are not part of the run.
        if (v != null && f.getDeclaringClass() == Phaser.class && v.getClass() == AtomicReference.class) {
            return new AtomicReference<>();
        }
        if (v instanceof AbstractQueuedSynchronizer && f.getDeclaringClass() == Semaphore.class) {
            Object n = UNSAFE.allocateInstance(v.getClass());
            CopySession.copyRaw(v, n, AbstractQueuedSynchronizer.class.getDeclaredField("state"));
            return n;
        }
        if (v instanceof Executor && f.getType() == Executor.class) {
            return (Executor) Runnable::run; // the maintenance of the copy is executed by the phantom thread
        }
        return copy(v, s);
    }

    // ---- buffers ----

    private static Object copyBuffer(ByteBuffer b, Class<?> c, CopySession s) throws Exception {
        if (!b.isDirect()) {
            return s.copyFields(b); // wraps the copy of the array, which other objects may use as well
        }
        // Mapped files are only read; position and limit must still be private.
        if (isMapped(b)) {
            return b.duplicate().order(b.order());
        }
        Object whole = attachment(b);
        if (whole instanceof ByteBuffer) { // a slice or duplicate: the copies share memory as well
            ByteBuffer n = ((ByteBuffer) copy(whole, s)).duplicate();
            n.clear();
            int start = (int) (address(b) - address((ByteBuffer) whole));
            n.position(start).limit(start + b.capacity());
            return withPosition(n.slice(), b);
        }
        ByteBuffer n = ByteBuffer.allocateDirect(b.capacity());
        ByteBuffer all = b.duplicate();
        all.clear();
        n.put(all);
        return withPosition(n, b);
    }

    private static ByteBuffer withPosition(ByteBuffer n, ByteBuffer b) {
        n.limit(b.limit()).position(b.position());
        return (b.isReadOnly() ? n.asReadOnlyBuffer() : n).order(b.order());
    }

    private static Object attachment(ByteBuffer b) throws Exception {
        Field att = Class.forName("java.nio.DirectByteBuffer").getDeclaredField("att");
        att.setAccessible(true);
        return att.get(b);
    }

    private static long address(ByteBuffer b) throws Exception {
        Field address = java.nio.Buffer.class.getDeclaredField("address");
        address.setAccessible(true);
        return address.getLong(b);
    }

    private static boolean isMapped(ByteBuffer b) throws Exception {
        if (!(b instanceof java.nio.MappedByteBuffer)) {
            return false;
        }
        Field fd = java.nio.MappedByteBuffer.class.getDeclaredField("fd");
        fd.setAccessible(true);
        Object origin = b;
        while (origin instanceof java.nio.MappedByteBuffer) { // slices refer to the buffer that they are part of
            if (fd.get(origin) != null) {
                return true;
            }
            origin = attachment((ByteBuffer) origin);
        }
        return false;
    }

    static Object publicClone(Object o) throws Exception {
        Method m = o.getClass().getMethod("clone");
        m.setAccessible(true);
        try {
            return m.invoke(o);
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof RuntimeException) {
                throw (RuntimeException) e.getCause();
            }
            if (e.getCause() instanceof CloneNotSupportedException) {
                throw new State.NotIsolated(o.getClass());
            }
            throw e;
        }
    }

    // ---- thread-local variables ----

    /** The value of the thread in production is the initial value. Changes stay in the run. */
    private static final class ShadowThreadLocal<T> extends ThreadLocal<T> {
        private final ThreadLocal<T> original;

        ShadowThreadLocal(ThreadLocal<T> original) {
            this.original = original;
        }

        @Override
        @SuppressWarnings("unchecked")
        protected T initialValue() {
            return (T) State.copy(original.get());
        }
    }

    private static final class ShadowInheritableThreadLocal<T> extends InheritableThreadLocal<T> {
        private final ThreadLocal<T> original;

        ShadowInheritableThreadLocal(ThreadLocal<T> original) {
            this.original = original;
        }

        @Override
        @SuppressWarnings("unchecked")
        protected T initialValue() {
            return (T) State.copy(original.get());
        }
    }

    /**
     * Copies the thread-local values of the target system from another thread to the calling one,
     * because a micro-forked thread skips the code that has set them.
     */
    static void copyThreadLocals(Thread from) {
        try {
            for (String kind : new String[]{"threadLocals", "inheritableThreadLocals"}) {
                Field f = Thread.class.getDeclaredField(kind);
                f.setAccessible(true);
                Object map = f.get(from);
                if (map == null) {
                    continue;
                }
                Object[] table = (Object[]) CopySession.valueOf(map, "table");
                for (Object entry : table.clone()) {
                    if (entry != null) {
                        copyThreadLocal((ThreadLocal<?>) ((WeakReference<?>) entry).get(), CopySession.valueOf(entry, "value"));
                    }
                }
            }
        } catch (Exception e) {
            throw new IllegalStateException("Cannot copy the thread-local variables of " + from.getName(), e);
        }
    }

    static Object threadLocal(Thread t, ThreadLocal<?> key) {
        try {
            Field f = Thread.class.getDeclaredField("threadLocals");
            f.setAccessible(true);
            Object map = f.get(t);
            if (map != null) {
                for (Object entry : ((Object[]) CopySession.valueOf(map, "table")).clone()) {
                    if (entry != null && ((WeakReference<?>) entry).get() == key) {
                        return CopySession.valueOf(entry, "value");
                    }
                }
            }
            return null;
        } catch (Exception e) {
            throw new IllegalStateException("Cannot read the thread-local variables of " + t.getName(), e);
        }
    }

    @SuppressWarnings("unchecked")
    private static void copyThreadLocal(ThreadLocal<?> key, Object value) {
        if (key == null || value == null) {
            return;
        }
        Class<?> c = value.getClass();
        String name = c.getName();
        boolean plain = isImmutable(value) || c.isArray() || value instanceof Collection || value instanceof Map
                || value instanceof java.text.Format || name.startsWith("java.util.concurrent.atomic.")
                || name.equals("java.lang.StringBuilder");
        // Other values belong to libraries, for example buffers of the logging system.
        if (key.getClass().getName().startsWith("java.") && !plain && !State.isInstrumented(c)) {
            return;
        }
        if (plain && (name.startsWith("java.") || c.isArray()) || State.isInstrumented(c)) {
            ((ThreadLocal<Object>) key).set(State.copy(value));
        }
    }


    static final sun.misc.Unsafe UNSAFE = unsafe();

    static Object allocate(Class<?> c) {
        try {
            return UNSAFE.allocateInstance(c);
        } catch (InstantiationException e) {
            throw new IllegalArgumentException(e);
        }
    }

    private static sun.misc.Unsafe unsafe() {
        try {
            Field f = sun.misc.Unsafe.class.getDeclaredField("theUnsafe");
            f.setAccessible(true);
            return (sun.misc.Unsafe) f.get(null);
        } catch (ReflectiveOperationException e) {
            throw new ExceptionInInitializerError(e);
        }
    }
}
