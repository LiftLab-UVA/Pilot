package org.pilot.concurrency;

import io.opentelemetry.context.Context;
import org.pilot.PilotUtil;
import org.pilot.State;
import org.pilot.WeakIdentityMap;
import org.pilot.concurrency.Checkpoint.Frame;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/**
 * Shared variables as a means of communication between threads (paper appendix B.3).
 *
 * The engine finds the fields on which the service loops of the system depend, and reports every
 * change that pilot code makes to one of them. Production threads in such a loop cannot see the
 * change. Those that wait with a time limit or sleep, and would therefore notice it in production,
 * are micro-forked. Those that are busy are forked when they wait the next time.
 */
public final class SharedState {
    private static final Logger LOG = LoggerFactory.getLogger(SharedState.class);

    /** A loop that reads the variable, written by the engine as CLASS|METHOD|CLASS.FIELD|... */
    private static final class Reader {
        final String cls;
        final String signature;
        /**
         * The path from the object of the loop to the owner of the variable; null for static variables,
         * and if the owner could not be determined.
         */
        final String[] path;

        Reader(String s) {
            String[] parts = s.split("\\|");
            cls = parts[0];
            signature = parts[1];
            boolean noPath = parts.length == 3 && (parts[2].equals(STATIC) || parts[2].equals(ANY));
            path = noPath ? null : Arrays.copyOfRange(parts, 2, parts.length);
        }

        boolean isIn(Frame f, Object self, Object owner) {
            return f.signature.equals(signature) && f.method.getDeclaringClass().getName().equals(cls)
                    && (path == null || self != null
                    && (follow(self, path, false) == owner || follow(self, path, true) == owner));
        }
    }

    /** A container that a loop reads, declared by the engine as METHOD|KIND|CLASS.FIELD|... */
    private static final class Poll {
        final String signature;
        final String kind;
        final String[] path;
        /** The type of the last field of the path. Objects of other types need no search. */
        final Class<?> type;

        Poll(Class<?> loop, String s) {
            String[] parts = s.split("\\|");
            signature = parts[0];
            kind = parts[1];
            path = Arrays.copyOfRange(parts, 2, parts.length);
            type = kind.equals(LOCAL) || path.length == 0 ? Object.class : type(loop, path[path.length - 1]);
        }

        private static Class<?> type(Class<?> loop, String step) {
            try {
                return field(loop.getClassLoader(), step).getType();
            } catch (ReflectiveOperationException | LinkageError e) {
                return Object.class;
            }
        }

        private boolean mayAsk(Object o, List<Object> containers) {
            if (type.isInstance(o)) {
                return true;
            }
            for (Object c : containers) {
                if (type.isInstance(c)) {
                    return true;
                }
            }
            return false;
        }

        /**
         * Whether the loop reads o.
         *
         * @param containers the objects that contain o in production
         */
        boolean asks(Frame f, Object self, Object o, List<Object> containers) {
            if (!f.signature.equals(signature) || !mayAsk(o, containers)) {
                return false;
            }
            if (kind.equals(LOCAL)) {
                if (f.locals != null) {
                    for (Object local : f.locals) {
                        if (local != null && contains(containers, local)) {
                            return true;
                        }
                    }
                }
                return false;
            }
            Object start = self;
            if (kind.equals(STATIC)) {
                start = f.method.getDeclaringClass().getClassLoader();
            } else if (self == null) {
                return false;
            }
            Object real = follow(start, path, false);
            if (real != null && contains(containers, real)) {
                return true;
            }
            Object current = follow(start, path, true);
            if (current == null) {
                return false;
            }
            return current == o || contains(containers, State.original(current));
        }

        private static boolean contains(List<Object> list, Object o) {
            for (Object x : list) {
                if (x == o) {
                    return true;
                }
            }
            return false;
        }
    }

    /**
     * Follows a path of fields from o.
     *
     * @param o a class loader if the first field is static
     * @param inThisRun whether to read the values of the run or those of production
     */
    private static Object follow(Object o, String[] path, boolean inThisRun) {
        for (String step : path) {
            if (o == null) {
                return null;
            }
            try {
                Field f;
                if (o instanceof ClassLoader) {
                    f = field((ClassLoader) o, step);
                    o = null;
                } else {
                    f = field(o.getClass(), step);
                }
                o = inThisRun ? State.currentValue(o, f) : f.get(o);
            } catch (ReflectiveOperationException e) {
                LOG.error("Cannot follow {}", step, e);
                return null;
            }
        }
        return o;
    }

    private static final String STATIC = "static";
    private static final String ANY = "any";
    private static final String LOCAL = "local";
    /** The containers that the loops of a class read. */
    private static final ClassValue<List<Poll>> POLLS = new ClassValue<List<Poll>>() {
        @Override
        protected List<Poll> computeValue(Class<?> c) {
            List<Poll> polls = new ArrayList<>();
            try {
                Method m = c.getDeclaredMethod("polls$pilot");
                m.setAccessible(true);
                for (String s : ((String) m.invoke(null)).split(",")) {
                    polls.add(new Poll(c, s));
                }
            } catch (NoSuchMethodException e) {
                // the class has no such loops
            } catch (ReflectiveOperationException e) {
                LOG.error("Cannot read what the loops of {} ask", c.getName(), e);
            }
            return polls;
        }
    };
    private static final Map<String, List<Reader>> READERS = new ConcurrentHashMap<>();
    private static final Map<List<Object>, Field> FIELDS = new ConcurrentHashMap<>();
    /** Forked threads that wait in a service loop. */
    private static final Set<Poller> POLLERS = ConcurrentHashMap.newKeySet();

    /** Per run: objects that no loop reads. This avoids a new search for each change of the same object. */
    private static final Map<Integer, WeakIdentityMap<Object, Long>> UNUSED = new ConcurrentHashMap<>();
    private static final long LOOK_AGAIN_NANOS = TimeUnit.MILLISECONDS.toNanos(10);

    static {
        ThreadManager.onCleanup(UNUSED::remove);
        ThreadManager.onCleanup(id -> POLLERS.forEach(p -> {
            if (p.pilotId == id) {
                LockSupport.unpark(p.thread);
            }
        }));
    }

    private SharedState() {
    }

    /** A field of a class that is not known yet. */
    private static Field field(ClassLoader loader, String name) throws ReflectiveOperationException {
        List<Object> key = Arrays.asList(loader, name);
        Field f = FIELDS.get(key);
        if (f == null) {
            f = field(Class.forName(name.substring(0, name.lastIndexOf('.')), false, loader), name);
            FIELDS.put(key, f);
        }
        return f;
    }

    private static Field field(Class<?> c, String name) throws NoSuchFieldException {
        List<Object> key = Arrays.asList(c, name);
        Field f = FIELDS.get(key);
        if (f == null) {
            int dot = name.lastIndexOf('.');
            Class<?> declaring = c;
            while (declaring != null && !declaring.getName().equals(name.substring(0, dot))) {
                declaring = declaring.getSuperclass();
            }
            if (declaring == null) {
                throw new NoSuchFieldException(name + " in " + c.getName());
            }
            f = declaring.getDeclaredField(name.substring(dot + 1));
            f.setAccessible(true);
            FIELDS.put(key, f);
        }
        return f;
    }

    /**
     * Hook after pilot code has changed a variable, or the object it refers to.
     *
     * @param owner the object with the field, or null for a static field
     * @param readers the loops that depend on it, separated by commas
     */
    public static void changed(Object owner, String readers) {
        if (!PilotUtil.isDryRun()) {
            return;
        }
        List<Reader> loops = READERS.computeIfAbsent(readers, k -> {
            List<Reader> l = new ArrayList<>();
            for (String s : k.split(",")) {
                l.add(new Reader(s));
            }
            return l;
        });
        int pilotId = PilotUtil.getPilotID();
        for (Poller p : POLLERS) {
            if (p.pilotId == pilotId && p.reads(loops, owner)) {
                p.wake();
            }
        }
        for (Thread t : ServiceThreads.in((f, self) -> isIn(loops, f, self, owner))) {
            Handoffs.to(t, false);
        }
    }

    /**
     * Hook after pilot code has changed a collection or an atomic variable that comes from a method, a
     * parameter or another collection, so that its field cannot be determined by the engine.
     */
    public static void mutated(Object o) {
        if (o == null || !PilotUtil.isDryRun()) {
            return;
        }
        int pilotId = PilotUtil.getPilotID();
        List<Object> containers = State.containers(o);
        for (Poller p : POLLERS) {
            if (p.pilotId == pilotId && p.asks(o, containers)) {
                p.wake();
            }
        }
        if (containers.isEmpty()) {
            return; // the object does not exist in production
        }
        WeakIdentityMap<Object, Long> unused = UNUSED.computeIfAbsent(pilotId, k -> new WeakIdentityMap<>());
        Long last = unused.get(o);
        if (last != null && System.nanoTime() - last < LOOK_AGAIN_NANOS) {
            return;
        }
        List<Thread> threads = ServiceThreads.in((f, self) -> asks(f, self, o, containers));
        if (threads.isEmpty()) {
            unused.put(o, System.nanoTime());
        }
        for (Thread t : threads) {
            Handoffs.to(t, false);
        }
    }

    private static boolean asks(Frame f, Object self, Object o, List<Object> containers) {
        for (Poll p : POLLS.get(f.method.getDeclaringClass())) {
            if (p.asks(f, self, o, containers)) {
                return true;
            }
        }
        return false;
    }

    private static boolean isIn(List<Reader> loops, Frame f, Object self, Object owner) {
        for (Reader r : loops) {
            if (r.isIn(f, self, owner)) {
                return true;
            }
        }
        return false;
    }

    // ---- idle phantom threads ----

    /** A phantom thread whose ticket is suspended while it waits with a time limit. */
    static final class Poller {
        final Thread thread = Thread.currentThread();
        final int pilotId = PilotUtil.getPilotID();
        private final List<Frame> origin = Checkpoint.origin();
        private final Ticket ticket;
        private volatile boolean woken;
        private volatile Context cause;

        Poller(Ticket ticket) {
            this.ticket = ticket;
        }

        private boolean reads(List<Reader> loops, Object owner) {
            if (origin != null) {
                for (Frame f : origin) {
                    if (isIn(loops, f, f.self, owner)) {
                        return true;
                    }
                }
            }
            return false;
        }

        private boolean asks(Object o, List<Object> containers) {
            if (origin != null) {
                for (Frame f : origin) {
                    if (SharedState.asks(f, f.self, o, containers)) {
                        return true;
                    }
                }
            }
            return false;
        }

        private void wake() {
            cause = Context.current();
            woken = true; // set first, so that the thread does not suspend its ticket any more
            ticket.resume();
            LockSupport.unpark(thread);
        }

        boolean isWoken() {
            return woken;
        }

        /** The context of the thread that has changed the variable, or null. */
        Context cause() {
            return cause;
        }
    }

    /** Registers the calling thread for changed() until the poller is removed. */
    static Poller poll(Ticket ticket) {
        Poller p = new Poller(ticket);
        POLLERS.add(p);
        return p;
    }

    static void remove(Poller p) {
        POLLERS.remove(p);
    }

    /** Sleeps without a registration. Returns early if the run changes a variable on which the loop depends. */
    static void sleep(Ticket ticket, long millis) throws InterruptedException {
        Poller p = poll(ticket);
        try {
            ticket.suspend(p::isWoken);
            long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(millis);
            for (long left; !p.woken && (left = deadline - System.nanoTime()) > 0; ) {
                PilotRuns.checkAborted();
                if (Thread.interrupted()) {
                    throw new InterruptedException();
                }
                LockSupport.parkNanos(p, left);
            }
        } finally {
            remove(p);
            ticket.resume();
        }
    }
}
