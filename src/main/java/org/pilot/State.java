package org.pilot;

import org.pilot.concurrency.Background;
import org.pilot.concurrency.LockManager;
import org.pilot.concurrency.PilotAbortedError;
import org.pilot.concurrency.PilotRuns;

import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Copies for shadow fields (paper section 4.4.1).
 *
 * The engine gives every field f a shadow used by pilot code. Its first access in a run calls
 * copy(f). Application objects are returned unchanged, because their own fields have shadows.
 * Objects of the Java library have no shadow fields, so mutable ones are copied, including nested
 * ones. A run copies each object once: two fields that share a map in production also share its
 * copy. The copies are made by {@link CopySession} and {@link LibraryCopy}.
 */
public final class State {
    private static final int CONCURRENT_RETRIES = 100;

    static final class Id {
        final Object o;

        Id(Object o) {
            this.o = o;
        }

        @Override
        public int hashCode() {
            return System.identityHashCode(o);
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof Id && ((Id) other).o == o;
        }
    }

    /** Per run: original to copy. Copies map to themselves. */
    private static final Map<Integer, Map<Id, Object>> COPIES = new ConcurrentHashMap<>();
    /** Per run: copy to original. */
    private static final Map<Integer, Map<Id, Object>> ORIGINALS = new ConcurrentHashMap<>();
    /**
     * Per run: a copy, and the objects that contained its original when they were copied, including the
     * original itself if it was copied directly.
     */
    private static final Map<Integer, Map<Id, List<Object>>> ROOTS = new ConcurrentHashMap<>();
    /** Per run: objects of libraries that it uses together with production. */
    private static final Map<Integer, Set<Id>> SHARED = new ConcurrentHashMap<>();

    /** Files, executors and other resources that a phantom thread has opened itself. */
    private static final WeakIdentityMap<Object, Integer> OWNED = new WeakIdentityMap<>();

    private static final ReentrantLock[] LOCKS = new ReentrantLock[256];

    static {
        for (int i = 0; i < LOCKS.length; i++) {
            LOCKS[i] = new ReentrantLock();
        }
    }

    private State() {
    }

    /** Thrown if a run would have to share an object that it can change. */
    static final class NotIsolated extends RuntimeException {
        NotIsolated(Class<?> c) {
            super(c.getName() + " is not isolated; list it in copied_types or shared_types");
        }
    }

    // ---- called by generated accessors ----

    private static ReentrantLock lockOf(Object owner) {
        int h = System.identityHashCode(owner);
        return LOCKS[(h ^ (h >>> 8)) & 255];
    }

    /** Protects the switch of a field to its shadow; owner is null for static fields. Held only briefly. */
    public static void lock(Object owner) {
        ReentrantLock l = lockOf(owner);
        l.lock();
        try {
            // The lock prevents a thread left over from an earlier run from overwriting the state of the
            // next run, which starts here after the earlier one was marked as over.
            PilotRuns.checkAborted();
            LockManager.checkSnapshot();
        } catch (PilotAbortedError e) {
            l.unlock();
            throw e;
        }
    }

    public static void unlock(Object owner) {
        lockOf(owner).unlock();
        LockManager.checkSnapshot();
    }

    /**
     * The value of a field for the current run.
     *
     * @param type declared type of the field
     */
    public static Object copy(Object o, Class<?> type) {
        Object c = copy(o);
        if (c == null || type.isInstance(c)) {
            return c;
        }
        if (o instanceof ThreadLocal) {
            return o; // a subclass in the application; a phantom thread has its own values
        }
        throw notIsolated(o, new NotIsolated(o.getClass()));
    }

    /** For a constant of an interface, which has no shadow; the code may serve both modes. */
    public static Object constant(Object o, Class<?> type) {
        return PilotUtil.isDryRun() ? copy(o, type) : o;
    }

    public static Object copy(Object o) {
        if (o == null) {
            return null;
        }
        try {
            PilotRuns.checkAborted(); // a leftover thread must not keep the copies of a finished run alive
            for (int i = 0; ; i++) {
                try {
                    return CopySession.copyGraph(o, copies(PilotUtil.getPilotID()),
                            ORIGINALS.computeIfAbsent(PilotUtil.getPilotID(), k -> new ConcurrentHashMap<>()),
                            ROOTS.computeIfAbsent(PilotUtil.getPilotID(), k -> new ConcurrentHashMap<>()));
                } catch (NotIsolated e) {
                    throw e;
                } catch (RuntimeException e) {
                    if (CopySession.isNested()) {
                        throw e; // the outer copy starts again
                    }
                    // Production is changing the collection. An unsynchronized read of a HashMap can then
                    // also fail with other exceptions than ConcurrentModificationException.
                    if (i == CONCURRENT_RETRIES) {
                        throw e;
                    }
                    java.util.concurrent.locks.LockSupport.parkNanos(i * 10_000L);
                }
            }
        } catch (PilotAbortedError e) {
            throw e;
        } catch (Exception e) {
            throw notIsolated(o, e);
        }
    }

    /** If the original were used instead, the run could modify production state. */
    private static PilotAbortedError notIsolated(Object o, Exception e) {
        IllegalStateException failure = new IllegalStateException("Cannot isolate an object of "
                + o.getClass() + (e instanceof NotIsolated ? ": " + e.getMessage() : ""), e);
        PilotUtil.error(failure);
        return new PilotAbortedError(failure.getMessage());
    }

    // ---- release ----

    /**
     * Per run: the objects of which it uses shadow fields, and the classes for static fields. They are
     * used to clear the shadow fields at the end of the run, so that production objects do not keep the
     * copies alive.
     */
    private static final Map<Integer, WeakIdentityMap<Object, Boolean>> TOUCHED = new ConcurrentHashMap<>();

    /** Called when a run uses a shadow field for the first time; owner is a class for a static field. */
    public static void touched(Object owner, int pilotId) {
        TOUCHED.computeIfAbsent(pilotId, k -> new WeakIdentityMap<>()).computeIfAbsent(owner, () -> true);
    }

    private static void release(int pilotId) {
        WeakIdentityMap<Object, Boolean> touched = TOUCHED.remove(pilotId);
        if (touched == null) {
            return;
        }
        touched.forEachKey(o -> {
            // The next run takes over the field under this lock.
            ReentrantLock l = lockOf(o instanceof Class ? null : o);
            l.lock();
            try {
                ShadowFields.release(o, pilotId);
            } finally {
                l.unlock();
            }
        });
    }

    // ---- ownership ----

    /** Marks a resource opened by a phantom thread, which needs no isolation from its own run. */
    public static <T> T own(T resource) {
        if (resource != null && PilotUtil.isDryRun()) {
            OWNED.put(resource, PilotUtil.getPilotID());
        }
        return resource;
    }

    public static boolean isOwned(Object resource) {
        return OWNED.get(resource) != null;
    }

    /**
     * Whether a phantom thread is about to use a connection, client or similar object of production.
     * The engine asks before the calls listed as resource_calls, which would change or close it.
     */
    public static boolean isShared(Object resource) {
        return resource != null && PilotUtil.isDryRun()
                && SHARED.getOrDefault(PilotUtil.getPilotID(), Collections.emptySet()).contains(new Id(resource));
    }

    static Object shared(Object o) {
        SHARED.computeIfAbsent(PilotUtil.getPilotID(), k -> ConcurrentHashMap.newKeySet()).add(new Id(o));
        return o;
    }

    /** For a micro-forked thread, which skips the code that has set the thread-local variables. */
    public static void copyThreadLocals(Thread from) {
        LibraryCopy.copyThreadLocals(from);
    }

    /** The value of a thread-local variable in another thread, or null if it has none. */
    public static Object threadLocal(Thread t, ThreadLocal<?> key) {
        return LibraryCopy.threadLocal(t, key);
    }

    /** An object whose constructor was not called. */
    public static Object allocate(Class<?> c) {
        return LibraryCopy.allocate(c);
    }

    /** Whether the engine has instrumented a class. */
    public static boolean isInstrumented(Class<?> c) {
        return LibraryTypes.isInstrumented(c);
    }

    /** The copy that the current run uses instead of o, or null if it has not touched o. */
    public static Object existingCopy(Object o, int pilotId) {
        Map<Id, Object> m = COPIES.get(pilotId);
        return m == null ? null : m.get(new Id(o));
    }

    /** The object of production that o is a copy of in the current run, else o itself. */
    public static Object original(Object o) {
        Map<Id, Object> m = ORIGINALS.get(PilotUtil.getPilotID());
        return m == null ? o : m.getOrDefault(new Id(o), o);
    }

    /** The objects of production that o or its original is part of; empty if the run has created o. */
    public static List<Object> containers(Object o) {
        Map<Id, List<Object>> m = ROOTS.get(PilotUtil.getPilotID());
        return m == null ? Collections.emptyList() : m.getOrDefault(new Id(o), Collections.emptyList());
    }

    /** The value of a field in the current run if it differs from production, else that of production. */
    public static Object currentValue(Object owner, Field f) throws ReflectiveOperationException {
        return ShadowFields.current(owner, f, PilotUtil.getPilotID());
    }

    /** The value of a field that is accessed by reflection; v is that of production. */
    public static Object read(Field f, Object owner, Object v) throws IllegalAccessException {
        Method get = ShadowFields.accessor(f, "$get");
        return get != null ? ShadowFields.invoke(get, f, owner)
                : LibraryTypes.isInstrumented(f.getDeclaringClass()) ? copy(v, f.getType().isPrimitive() ? Object.class
                : f.getType()) : v;
    }

    /** @return false if the field has no shadow */
    public static boolean write(Field f, Object owner, Object v) throws IllegalAccessException {
        Method set = ShadowFields.accessor(f, "$set");
        if (set == null) {
            return false;
        }
        ShadowFields.invoke(set, f, owner, v);
        return true;
    }

    /** The address where the current run stores the field of o that an AtomicXFieldUpdater changes, or -1. */
    public static long shadowOffset(Object updater, Object o) {
        return ShadowFields.offset(updater, o);
    }

    public static sun.misc.Unsafe unsafe() {
        return LibraryCopy.UNSAFE;
    }

    private static Map<Id, Object> copies(int id) {
        return COPIES.computeIfAbsent(id, k -> new ConcurrentHashMap<>());
    }

    /**
     * For a field with a list of work in progress in production threads (detached_fields). A run cannot
     * wait for this work, so it starts with an empty collection.
     */
    public static Object detached(Object copy) {
        if (copy instanceof Collection) {
            ((Collection<?>) copy).clear();
        } else if (copy instanceof Map) {
            ((Map<?, ?>) copy).clear();
        } else if (copy != null) {
            throw new IllegalStateException("detached_fields: neither a collection nor a map: " + copy.getClass());
        }
        return copy;
    }

    private static final ThreadLocal<Set<Id>> SNAPSHOT = ThreadLocal.withInitial(HashSet::new);

    /**
     * For the classes in snapshot_types, after a run has copied the first field: copies the other fields
     * as well, and those of other such objects that they refer to. Production may change these objects
     * between two critical sections of the run, which would lead to a mixture of old and new values.
     */
    public static void snapshot(Object o, int pilotId) {
        Set<Id> active = SNAPSHOT.get();
        Id id = new Id(o);
        if (!active.add(id)) {
            return;
        }
        try {
            for (Class<?> c = o.getClass(); c != null && LibraryTypes.isSnapshot(c); c = c.getSuperclass()) {
                for (Method m : c.getDeclaredMethods()) {
                    if (m.getName().endsWith("$init") && m.getParameterCount() == 2) {
                        m.setAccessible(true);
                        m.invoke(null, o, pilotId);
                    }
                }
                for (Field f : c.getDeclaredFields()) {
                    boolean isStatic = java.lang.reflect.Modifier.isStatic(f.getModifiers());
                    if (!isStatic && !f.getType().isPrimitive() && !f.getName().contains("$")) {
                        f.setAccessible(true);
                        Object v = f.get(o);
                        if (v != null && LibraryTypes.isSnapshot(v.getClass())) {
                            snapshot(v, pilotId);
                        }
                    }
                }
            }
        } catch (InvocationTargetException e) {
            if (e.getCause() instanceof Error) {
                throw (Error) e.getCause();
            }
            throw new IllegalStateException(e.getCause());
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        } finally {
            active.remove(id);
        }
    }

    public static void discard(int pilotId) {
        COPIES.remove(pilotId);
        ORIGINALS.remove(pilotId);
        ROOTS.remove(pilotId);
        SHARED.remove(pilotId);
        Background.run(() -> release(pilotId)); // there may be many objects
    }
}
