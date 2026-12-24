package org.pilot.concurrency;

import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import org.pilot.Observation;
import org.pilot.PilotUtil;
import org.pilot.State;
import org.pilot.concurrency.Checkpoint.Frame;
import org.pilot.concurrency.Checkpoint.Wakeup;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Array;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Continues a waiting production thread as a phantom thread (paper appendix B.1). */
final class MicroFork {
    private static final Logger LOG = LoggerFactory.getLogger(MicroFork.class);

    /**
     * Per run: the activations that were already forked. The same activation is not forked again when
     * its loop waits again.
     */
    private static final Map<Integer, Map<List<Object>, Fork>> FORKED = new ConcurrentHashMap<>();
    /** Reasons that were already logged. */
    private static final Set<String> REFUSED = ConcurrentHashMap.newKeySet();

    static {
        ThreadManager.onCleanup(FORKED::remove);
    }

    private MicroFork() {
    }

    private static final class Identity {
        final Object o;

        Identity(Object o) {
            this.o = o;
        }

        @Override
        public int hashCode() {
            return System.identityHashCode(o);
        }

        @Override
        public boolean equals(Object other) {
            return other instanceof Identity && ((Identity) other).o == o;
        }
    }

    private static List<Object> activation(Thread t, Frame root) {
        return Arrays.asList(t, root.method, new Identity(root.self));
    }

    /** Whether the run has a phantom thread that continues the work of t. */
    static boolean isForked(Thread t, int pilotId) {
        List<Frame> frames = ServiceThreads.of(t).frames();
        return !frames.isEmpty() && FORKED.getOrDefault(pilotId, Collections.emptyMap())
                .containsKey(activation(t, frames.get(0)));
    }

    /** The phantom thread that continues the work of t, or t itself. */
    static Thread phantomOf(Thread t, int pilotId) {
        List<Frame> frames = ServiceThreads.of(t).frames();
        Fork f = frames.isEmpty() ? null : FORKED.getOrDefault(pilotId, Collections.emptyMap())
                .get(activation(t, frames.get(0)));
        return f == null ? t : f.phantom;
    }

    /** The forks of a run in this process. */
    static Collection<Fork> of(int pilotId) {
        return FORKED.getOrDefault(pilotId, Collections.emptyMap()).values();
    }

    /** The position where a thread waits. */
    static final class Position {
        private final Thread thread;
        private final List<Frame> frames;
        private final int holds;
        private final Map<Integer, Integer> monitors;

        private Position(Thread thread, List<Frame> frames, int holds, Map<Integer, Integer> monitors) {
            this.thread = thread;
            this.frames = frames;
            this.holds = holds;
            this.monitors = monitors;
        }

        /**
         * The hold count of the lock, which a thread that was captured before its wait only reports at
         * the wait.
         */
        private int holds() {
            ServiceThreads.Stack now = ServiceThreads.of(thread);
            int h = now.holds();
            return now.frames().equals(frames) ? h : holds;
        }
    }

    /** The position of t, which waits or is about to, or null if it cannot be continued from there. */
    static Position capture(Thread t) {
        ServiceThreads.Stack stack = ServiceThreads.of(t);
        List<Frame> frames = stack.frames();
        int holds = stack.holds();
        StackTraceElement[] trace = t.getStackTrace();
        String problem = frames.isEmpty() ? "it runs no method with checkpoints"
                : !frames.get(0).isRoot() ? "it was not started for " + frames.get(0).method
                : frames.get(frames.size() - 1).waitKind() == Checkpoint.CALL ? "it does not wait"
                : interposed(frames, trace);
        Map<Integer, Integer> monitors = problem == null ? Fork.monitorsOf(t) : Collections.emptyMap();
        if (problem == null && !stack.frames().equals(frames)) {
            problem = "it does not wait any more";
        }
        if (problem != null) {
            if (REFUSED.add(problem)) {
                LOG.info("Cannot micro-fork {}: {}", t.getName(), problem);
            }
            return null;
        }
        return new Position(t, frames, holds, monitors);
    }

    /**
     * Continues a thread under ctx.
     *
     * @param signalled whether its wait ends by a signal
     * @return the phantom thread, or null if p is null or the thread was forked before in this run
     */
    static Thread fork(Position p, boolean signalled, Context ctx) {
        if (p == null) {
            return null;
        }
        Frame root = p.frames.get(0);
        int pilotId = PilotUtil.getPilotID(ctx);
        PilotRuns.checkAborted(pilotId);
        Fork fork = new Fork(p.thread, p.frames, p.monitors);
        Thread phantom = new Thread(() -> Checkpoint.run(fork, new Wakeup(signalled, p::holds), () -> invoke(p.thread, root)),
                p.thread.getName() + "$phantom");
        fork.phantom = phantom;
        phantom.setDaemon(true);
        phantom.setContextClassLoader(p.thread.getContextClassLoader());
        if (FORKED.computeIfAbsent(pilotId, k -> new ConcurrentHashMap<>())
                .putIfAbsent(activation(p.thread, root), fork) != null) {
            return null;
        }
        RunRecorder.add(pilotId, Observation.Kind.FORK, p.thread.getName() + " at "
                + p.frames.get(p.frames.size() - 1).describe());
        try (Scope ignored = ctx.makeCurrent()) {
            PilotUtil.startThread(State.own(phantom));
        }
        return phantom;
    }

    private static void invoke(Thread original, Frame root) {
        try {
            State.copyThreadLocals(original);
            ThreadManager.tagLog(PilotUtil.getPilotID()); // the log context of the original has no run
            root.method.invoke(root.self, defaults(root.method));
        } catch (InvocationTargetException e) {
            PilotUtil.error(e.getCause());
        } catch (IllegalAccessException e) {
            PilotUtil.error(e);
        }
    }

    /**
     * A method without a checkpoint between two frames would run from its start in the phantom thread,
     * and repeat what the original has already done.
     *
     * @return a description of such a method, or null
     */
    static String interposed(List<Frame> frames, StackTraceElement[] trace) {
        int next = 0;
        for (int i = trace.length - 1; i >= 0; i--) {
            StackTraceElement e = trace[i];
            if (next < frames.size() && is(e, frames.get(next))) {
                next++;
            } else if (next > 0 && next < frames.size() && !forwards(e, frames.get(next))) {
                return "no checkpoint in " + e + ", which leads to " + frames.get(next).method;
            }
        }
        return next == frames.size() ? null : "it left " + frames.get(next).method;
    }

    private static final String PILOT = "$pilot";
    private static final String SYNC = "$sync";

    /** Whether e is the production version of the method of f. */
    private static boolean is(StackTraceElement e, Frame f) {
        String name = f.method.getName();
        if (name.endsWith(PILOT)) {
            name = name.substring(0, name.length() - PILOT.length());
        }
        if (!e.getClassName().equals(f.method.getDeclaringClass().getName())) {
            return false;
        }
        // A synchronized method m only calls m$sync, which has the checkpoints.
        return e.getMethodName().equals(name + SYNC)
                || e.getMethodName().equals(name) && !hasMethod(f.method.getDeclaringClass(), name + SYNC);
    }

    private static boolean hasMethod(Class<?> c, String name) {
        for (Method m : c.getDeclaredMethods()) {
            if (m.getName().equals(name)) {
                return true;
            }
        }
        return false;
    }

    /** Generated methods that only call another one: m for m$sync, bridges, and access$000. */
    private static boolean forwards(StackTraceElement e, Frame to) {
        return e.getMethodName().startsWith("access$") || (to.method.getName()).startsWith(e.getMethodName() + "$");
    }

    /**
     * Placeholder arguments. The pilot method overwrites its parameters with the values from the
     * checkpoint.
     */
    private static Object[] defaults(Method m) {
        Class<?>[] types = m.getParameterTypes();
        Object[] args = new Object[types.length];
        for (int i = 0; i < types.length; i++) {
            if (types[i].isPrimitive()) {
                args[i] = Array.get(Array.newInstance(types[i], 1), 0);
            }
        }
        return args;
    }
}
