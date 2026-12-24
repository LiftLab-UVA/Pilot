package org.pilot.concurrency;

import org.pilot.PilotConfig;
import org.pilot.PilotUtil;
import org.pilot.State;

import java.lang.invoke.MethodType;
import java.lang.reflect.Method;
import java.util.ArrayDeque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntSupplier;

/**
 * Checkpoints around the call sites where a service thread may wait (paper appendix B.1). The
 * engine inserts the calls of these methods.
 *
 * Production methods push a frame before each call on the path to a wait and pop it afterwards. A
 * micro-fork (see {@link MicroFork}) copies those frames and invokes the outermost method again on
 * a new thread. Each pilot method then restores its locals and jumps to the recorded call site,
 * until the innermost frame reaches the wait, which returns at once.
 */
public final class Checkpoint {
    // Kinds of call sites, with the same numbers as in the engine.
    /** A call of another method with checkpoints. */
    static final int CALL = 0;
    /** A wait without a time limit: only a signal has an effect on the thread. */
    static final int SIGNAL = 1;
    /** A wait with a time limit: the thread also reads changed shared variables after it. */
    static final int TIMED = 2;
    static final int SLEEP = 3;
    /** Added in the methods in which threads and tasks start. */
    static final int ROOT = 4;

    // How idle a phantom thread is while it waits at a site. The first four numbers are also used by the
    // engine.
    /** Waits for other work to complete. */
    static final int BUSY = 0;
    /**
     * A loop calls a method that waits, for work or for a result. The thread only counts as idle after a
     * long wait.
     */
    static final int LATER = 1;
    /**
     * A wait or sleep. The thread is idle if it was forked in this method, otherwise the level of the
     * caller applies.
     */
    static final int WAIT = 2;
    /** A wait in the loop of the method in which the thread starts. The thread is idle. */
    static final int IDLE_NOW = 3;

    /** One activation of an instrumented method, stopped at a call site. */
    static final class Frame {
        final Method method; // the pilot version
        final String signature;
        final Object self;
        final int callSite;
        final int kind;
        final Object[] locals;

        Frame(Method method, String signature, Object self, int callSite, int kind, Object[] locals) {
            this.method = method;
            this.signature = signature;
            this.self = self;
            this.callSite = callSite;
            this.kind = kind;
            this.locals = locals;
        }

        String describe() {
            return method.getDeclaringClass().getName() + "." + method.getName().replaceAll("\\$(pilot|sync|body)", "");
        }

        boolean isRoot() {
            return (kind & ROOT) != 0;
        }

        /** CALL if the thread is not at a wait. */
        int waitKind() {
            return kind & ~ROOT;
        }
    }

    /** How the wait ends at which a forked thread starts. */
    static final class Wakeup {
        /** Whether a signal has arrived. Otherwise the thread continues as after a timeout. */
        final boolean signalled;
        /** How often the original holds the lock of the condition that it waits for. */
        final IntSupplier holds;

        Wakeup(boolean signalled, IntSupplier holds) {
            this.signalled = signalled;
            this.holds = holds;
        }
    }

    private static final class Resume {
        final ArrayDeque<Frame> frames;
        final Fork fork;
        Frame current;
        Wakeup wakeup;

        Resume(Fork fork, Wakeup wakeup) {
            this.fork = fork;
            this.frames = new ArrayDeque<>(fork.origin);
            this.wakeup = wakeup;
        }
    }

    private static final ThreadLocal<Resume> RESUME = new ThreadLocal<>();
    private static final ThreadLocal<Integer> IDLE = ThreadLocal.withInitial(() -> BUSY);

    private Checkpoint() {
    }

    // ---- production methods ----

    /**
     * Before a call site.
     *
     * @param owner     class that declares the method
     * @param signature JVM name and descriptor of the pilot method, for example "run$pilot()V"
     * @param locals    live locals, in the order the pilot method restores them
     */
    public static void push(Class<?> owner, String signature, Object self, int callSite, int kind,
                            Object[] locals) {
        if (!PilotUtil.isDryRun()) {
            ServiceThreads.push(new Frame(MethodCache.find(owner, signature), signature, self, callSite,
                    kind, locals));
        }
    }

    /** After a call site, on normal and exceptional exit. */
    public static void pop() {
        if (!PilotUtil.isDryRun()) {
            ServiceThreads.pop();
        }
    }

    // ---- pilot methods ----

    /**
     * At the entry of a pilot method.
     *
     * @return the locals to restore if this activation is being fast-forwarded, else null
     */
    public static Object[] resume(Class<?> owner, String signature) {
        Resume r = RESUME.get();
        if (r == null || r.frames.isEmpty()
                || !r.frames.peekFirst().method.equals(MethodCache.find(owner, signature))) {
            return null;
        }
        r.current = r.frames.pollFirst();
        Object[] locals = r.current.locals.clone();
        for (int i = 0; i < locals.length; i++) {
            locals[i] = State.copy(locals[i]); // the production thread continues to use its own object
        }
        return locals;
    }

    /** Called after resume() has returned locals: the call site to jump to. */
    public static int resumeCallSite() {
        return RESUME.get().current.callSite;
    }

    /**
     * Called before a call site of a pilot method: sets how idle the thread is while it waits there.
     *
     * @return the value to pass to leave() after the call site
     */
    public static int enter(Class<?> owner, String signature, int idle) {
        int before = IDLE.get();
        if (idle != WAIT) {
            IDLE.set(idle);
        } else if (isForkedIn(MethodCache.find(owner, signature))) {
            IDLE.set(IDLE_NOW);
        }
        return before;
    }

    private static boolean isForkedIn(Method m) {
        Resume r = RESUME.get();
        if (r != null) {
            for (Frame f : r.fork.origin) {
                if (f.method.equals(m)) {
                    return true;
                }
            }
        }
        return false;
    }

    public static void leave(int before) {
        IDLE.set(before);
    }

    // ---- for the waits ----

    /** Whether this thread was forked, in which case it does not hold the locks of skipped code. */
    static boolean isForked() {
        return RESUME.get() != null;
    }

    /**
     * The number of milliseconds after which the calling phantom thread counts as an idle service thread
     * while it waits, or -1 for never. A run does not wait for idle threads.
     */
    static long idleAfterMillis() {
        int idle = IDLE.get();
        return idle == IDLE_NOW ? 0 : idle == LATER ? PilotConfig.idleWaitMillis() : -1;
    }

    /** The position from which the calling thread was forked, or null. */
    static Fork fork() {
        Resume r = RESUME.get();
        return r == null ? null : r.fork;
    }

    /**
     * Whether the calling thread is still being fast-forwarded to the place where it was forked. The
     * methods that it enters until then were called before the run.
     */
    public static boolean isResuming() {
        Resume r = RESUME.get();
        return r != null && !r.frames.isEmpty();
    }

    /** The production frames that the calling thread was forked from, or null. */
    static List<Frame> origin() {
        Resume r = RESUME.get();
        return r == null ? null : r.fork.origin;
    }

    /** Returned once in a forked thread, for the wait at which the original is blocked; null afterwards. */
    static Wakeup takeWakeup() {
        Resume r = RESUME.get();
        if (r == null || !r.frames.isEmpty()) {
            return null;
        }
        Wakeup w = r.wakeup;
        r.wakeup = null;
        return w;
    }

    static void run(Fork fork, Wakeup wakeup, Runnable body) {
        RESUME.set(new Resume(fork, wakeup));
        try {
            body.run();
        } finally {
            RESUME.remove();
            IDLE.remove();
        }
    }

    // ---- methods ----

    private static final class MethodCache {
        private static final ClassValue<Map<String, Method>> CACHE = new ClassValue<Map<String, Method>>() {
            @Override
            protected Map<String, Method> computeValue(Class<?> type) {
                Map<String, Method> methods = new HashMap<>();
                for (Method m : type.getDeclaredMethods()) {
                    m.setAccessible(true);
                    methods.put(m.getName() + MethodType.methodType(m.getReturnType(), m.getParameterTypes())
                            .toMethodDescriptorString(), m);
                }
                return methods;
            }
        };

        static Method find(Class<?> owner, String signature) {
            Method m = CACHE.get(owner).get(signature);
            if (m == null) {
                throw new IllegalStateException("no method " + signature + " in " + owner.getName());
            }
            return m;
        }
    }
}
