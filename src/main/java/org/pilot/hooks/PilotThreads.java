package org.pilot.hooks;

import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import org.pilot.PilotUtil;
import org.pilot.State;
import org.pilot.concurrency.LockManager;
import org.pilot.concurrency.Parking;
import org.pilot.concurrency.PilotAbortedError;
import org.pilot.concurrency.PhantomThreads;
import org.pilot.concurrency.PhantomTask;
import org.pilot.concurrency.SpawnChain;
import org.pilot.concurrency.ThreadManager;
import org.pilot.concurrency.Ticket;
import org.pilot.trace.Recording;

import java.lang.reflect.Field;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/** Replacements for instance and static methods of Thread. */
public final class PilotThreads {
    /** Suffix that the engine gives to the original run() of Thread subclasses. */
    public static final String RUN_BODY = "run$body";

    private static final class Handoff {
        final Context ctx;
        final Ticket ticket;

        Handoff(Thread t) {
            ctx = SpawnChain.extend(Context.current(), t.getClass().getName());
            ticket = Ticket.register();
        }
    }

    private static final Map<Thread, Handoff> STARTING = new ConcurrentHashMap<>();
    private static final Map<Thread, Context> RECORDED = new ConcurrentHashMap<>();
    /** Per run: production threads that the run has started, with the threads that run in their place. */
    private static final Map<Integer, Map<Thread, Thread>> STAND_INS = new ConcurrentHashMap<>();

    static {
        ThreadManager.onCleanup(STAND_INS::remove);
    }
    private static final Field TARGET = target();

    private PilotThreads() {
    }

    public static void start(Thread t) {
        if (!PilotUtil.isDryRun()) {
            if (Recording.isRecorded()) {
                record(t);
            }
            t.start();
            return;
        }
        if (!State.isOwned(t)) {
            startStandIn(t);
            return;
        }
        try {
            Runnable target = (Runnable) TARGET.get(t);
            if (entersByItself(t.getClass())) {
                STARTING.put(t, new Handoff(t));
            } else if (target != null && inheritsRun(t.getClass())) {
                TARGET.set(t, PhantomTask.wrap(target, PhantomTask.Kind.RUNNABLE));
            } else {
                throw notInstrumented(t);
            }
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
        t.start();
    }

    /** Wraps a thread that production starts for a recorded recovery. */
    private static void record(Thread t) {
        try {
            if (entersByItself(t.getClass())) {
                RECORDED.put(t, Context.current());
            } else if (inheritsRun(t.getClass())) {
                TARGET.set(t, Recording.wrap((Runnable) TARGET.get(t)));
            }
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }

    /** A Thread object can be started only once, and production still needs the threads that it has created. */
    private static void startStandIn(Thread t) {
        if (!entersByItself(t.getClass()) && !inheritsRun(t.getClass())) {
            throw notInstrumented(t);
        }
        Thread s = new Thread(PhantomTask.wrap((Runnable) t::run, function(t), PhantomTask.Kind.RUNNABLE),
                t.getName());
        if (STAND_INS.computeIfAbsent(PilotUtil.getPilotID(), k -> new ConcurrentHashMap<>()).putIfAbsent(t, s) != null) {
            throw new IllegalThreadStateException();
        }
        s.setDaemon(true);
        s.setContextClassLoader(t.getContextClassLoader());
        s.start();
    }

    private static String function(Thread t) {
        try {
            Object target = inheritsRun(t.getClass()) ? TARGET.get(t) : null;
            return (target == null ? t : target).getClass().getName();
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }

    private static IllegalStateException notInstrumented(Thread t) {
        return new IllegalStateException(t.getClass().getName()
                + " is not instrumented and would run in production mode");
    }

    /** The thread that replaces t in the current run. */
    private static Thread actual(Thread t) {
        if (!PilotUtil.isDryRun()) {
            return t;
        }
        Thread s = STAND_INS.getOrDefault(PilotUtil.getPilotID(), Collections.emptyMap()).get(t);
        return s != null ? s : PhantomThreads.continuationOf(t);
    }

    public static void join(Thread t) throws InterruptedException {
        actual(t).join();
    }

    public static void join(Thread t, long millis) throws InterruptedException {
        actual(t).join(millis);
    }

    public static void join(Thread t, long millis, int nanos) throws InterruptedException {
        actual(t).join(millis, nanos);
    }

    public static boolean isAlive(Thread t) {
        return actual(t).isAlive();
    }

    public static boolean isInterrupted(Thread t) {
        return actual(t).isInterrupted();
    }

    /** The production thread is not woken. If it is parked, it is micro-forked. */
    public static void unpark(Thread t) {
        if (!PilotUtil.isDryRun()) {
            Parking.originalUnparks(t);
            LockSupport.unpark(t);
        } else if (t != null) {
            Thread a = actual(t);
            Parking.unpark(a, a != t || PhantomThreads.contains(t));
        }
    }

    public static void park() {
        park(null);
    }

    public static void park(Object blocker) {
        if (PilotUtil.isDryRun()) {
            Parking.park(Long.MAX_VALUE);
            return;
        }
        Object n = Parking.enter();
        try {
            LockSupport.park(blocker);
        } finally {
            Parking.leave(n);
        }
    }

    public static void parkNanos(long nanos) {
        parkNanos(null, nanos);
    }

    public static void parkNanos(Object blocker, long nanos) {
        if (PilotUtil.isDryRun()) {
            Parking.park(nanos);
            return;
        }
        Object n = Parking.enter();
        try {
            LockSupport.parkNanos(blocker, nanos);
        } finally {
            Parking.leave(n);
        }
    }

    public static void parkUntil(long deadline) {
        parkUntil(null, deadline);
    }

    public static void parkUntil(Object blocker, long deadline) {
        parkNanos(blocker, TimeUnit.MILLISECONDS.toNanos(deadline - System.currentTimeMillis()));
    }

    /** Whether the engine put enter() into the run() that this class executes. */
    private static boolean entersByItself(Class<?> c) {
        for (; c != Thread.class; c = c.getSuperclass()) {
            for (java.lang.reflect.Method m : c.getDeclaredMethods()) {
                if (m.getName().equals(RUN_BODY)) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean inheritsRun(Class<?> c) {
        try {
            return c.getMethod("run").getDeclaringClass() == Thread.class;
        } catch (NoSuchMethodException e) {
            throw new AssertionError(e);
        }
    }

    /** First statement of run() in Thread subclasses. */
    public static Scope enter(Thread t) {
        Handoff h = STARTING.remove(t);
        if (h != null) {
            return ThreadManager.enter(h.ctx, h.ticket);
        }
        Context recorded = RECORDED.remove(t);
        return recorded == null ? Scope.noop() : recorded.makeCurrent();
    }

    /** Handler of run() in Thread subclasses. */
    public static void failed(Throwable t) {
        if (PilotUtil.isDryRun() && !(t instanceof PilotAbortedError)) {
            PilotUtil.error(t);
        }
    }

    /** A run may interrupt only its own threads. */
    public static void interrupt(Thread t) {
        if (!PilotUtil.isDryRun() || t == Thread.currentThread()) {
            t.interrupt();
        } else {
            PhantomThreads.interrupt(actual(t));
        }
    }

    public static boolean holdsLock(Object o) {
        return LockManager.holdsLock(o);
    }

    public static void sleep(long millis) throws InterruptedException {
        sleep(millis, 0);
    }

    public static void sleep(long millis, int nanos) throws InterruptedException {
        if (PilotUtil.isDryRun()) {
            ThreadManager.sleep(millis);
        } else {
            Thread.sleep(millis, nanos);
        }
    }

    private static Field target() {
        try {
            Field f = Thread.class.getDeclaredField("target");
            f.setAccessible(true);
            return f;
        } catch (NoSuchFieldException e) {
            throw new IllegalStateException("The pilot runtime needs JDK 8", e);
        }
    }
}
