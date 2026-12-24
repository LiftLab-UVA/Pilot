package org.pilot.concurrency;

import org.pilot.PilotUtil;
import org.pilot.State;
import org.pilot.WeakIdentityMap;

import java.lang.invoke.MethodHandle;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.MethodType;
import java.lang.ref.WeakReference;
import java.lang.reflect.Field;
import java.util.Collection;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Speculative version of Java monitors. The engine rewrites synchronized blocks, synchronized
 * methods and wait/notify of pilot code to the phantom* methods. In production code it adds
 * originalEntered() after monitor entry and redirects Object.wait/notify to the original* methods.
 */
public final class LockManager {
    private static final class Monitor {
        final ReentrantLock phantomSide = new ReentrantLock(true);
        final PhantomGate gate;
        final PhantomWaitQueue queue = new PhantomWaitQueue();

        Monitor(Object o) {
            WeakReference<Object> ref = new WeakReference<>(o);
            gate = new PhantomGate(phantomSide, phantomSide::getHoldCount, new PhantomGate.RealLock() {
                @Override
                public boolean isHeld(Collection<Fork> heirs) {
                    return heirs.isEmpty() && heldByProduction(ref.get());
                }

                @Override
                public int holds(Fork f) {
                    return f.monitorHolds(ref.get());
                }

                @Override
                public boolean isEnteredAgain() {
                    return true; // the thread is being fast-forwarded, see Monitors in the engine
                }
            });
        }
    }

    private static final WeakIdentityMap<Object, Monitor> MONITORS = new WeakIdentityMap<>();
    private static final MethodHandle TRY_ENTER = unsafe("tryMonitorEnter", boolean.class);
    private static final MethodHandle EXIT = unsafe("monitorExit", void.class);

    private LockManager() {
    }

    /**
     * Called before and after a phantom thread copies production state. Aborts the run if the copy may
     * be inconsistent.
     */
    public static void checkSnapshot() {
        PhantomGate.checkSnapshot();
    }

    public static void phantomEnter(Object o) {
        monitor(o).gate.enter();
    }

    public static void phantomExit(Object o) {
        // The monitor is not held if this thread was forked inside the block and the original has left it
        // since.
        PhantomGate gate = monitor(o).gate;
        if (gate.heldByCurrentThread()) {
            gate.exit();
        }
    }

    // For code that serves both modes, such as constructors.

    /** @return the object whose monitor the caller has to enter: o, or in a run one that production never uses */
    public static Object enter(Object o) {
        if (!PilotUtil.isDryRun()) {
            return o;
        }
        phantomEnter(o);
        return monitor(o);
    }

    public static void exit(Object o) {
        if (PilotUtil.isDryRun()) {
            phantomExit(o);
        }
    }

    /** A phantom thread holds the pilot side of a monitor, not the monitor itself. */
    public static boolean holdsLock(Object o) {
        if (!PilotUtil.isDryRun()) {
            return Thread.holdsLock(o);
        }
        return monitor(o).gate.heldByCurrentThread() || Thread.holdsLock(o);
    }

    // Replacements for Object.wait and notify in all instrumented code.

    public static void wait(Object o) throws InterruptedException {
        wait(o, 0L);
    }

    public static void wait(Object o, long millis, int nanos) throws InterruptedException {
        wait(o, nanos > 0 ? millis + 1 : millis);
    }

    public static void wait(Object o, long millis) throws InterruptedException {
        if (PilotUtil.isDryRun()) {
            phantomWait(o, millis);
        } else {
            originalWait(o, millis);
        }
    }

    public static void notify(Object o) {
        if (PilotUtil.isDryRun()) {
            phantomNotify(o);
        } else {
            originalNotify(o);
        }
    }

    public static void notifyAll(Object o) {
        if (PilotUtil.isDryRun()) {
            phantomNotifyAll(o);
        } else {
            originalNotifyAll(o);
        }
    }

    public static void phantomWait(Object o) throws InterruptedException {
        phantomWait(o, 0);
    }

    public static void phantomWait(Object o, long millis) throws InterruptedException {
        Monitor m = monitor(o);
        Checkpoint.Wakeup w = Checkpoint.takeWakeup();
        if (w != null) {
            if (!m.gate.heldByCurrentThread()) {
                m.gate.enter();
            }
            return;
        }
        if (!m.gate.heldByCurrentThread()) {
            if (!Checkpoint.isForked()) {
                throw new IllegalMonitorStateException();
            }
            m.gate.enter();
        }
        PhantomWaitQueue.Node n = m.queue.enterPhantom();
        long epoch = m.queue.signalEpoch();
        int holds = m.gate.exitAll();
        try {
            m.queue.park(n, epoch, millis == 0 ? PhantomGate.FOREVER : TimeUnit.MILLISECONDS.toNanos(millis), true);
        } finally {
            m.gate.enterAll(holds);
        }
    }

    public static void phantomNotify(Object o) {
        monitor(o).queue.signal();
    }

    public static void phantomNotifyAll(Object o) {
        monitor(o).queue.signalAll();
    }

    /**
     * Production side, called after a monitor was entered. Costs one map lookup, and only while pilot
     * runs use monitors.
     */
    public static void originalEntered(Object o) {
        Monitor m = MONITORS.get(o);
        if (m != null && !PilotUtil.isDryRun()) {
            m.gate.checkConflict("monitor of " + o.getClass().getName());
        }
    }

    public static void originalWait(Object o) throws InterruptedException {
        originalWait(o, 0);
    }

    public static void originalWait(Object o, long millis) throws InterruptedException {
        Monitor m = monitor(o);
        PhantomWaitQueue.Node n = m.queue.enterOriginal();
        try {
            o.wait(millis);
        } finally {
            m.queue.leave(n);
            m.gate.checkConflict("monitor of " + o.getClass().getName());
        }
    }

    public static void originalNotify(Object o) {
        originalWakes(o, false);
        o.notify();
        originalSignalled(o);
    }

    public static void originalNotifyAll(Object o) {
        originalWakes(o, true);
        o.notifyAll();
        originalSignalled(o);
    }

    private static void originalWakes(Object o, boolean all) {
        Monitor m = MONITORS.get(o);
        if (m != null) {
            m.queue.originalWakes(all);
        }
    }

    private static void originalSignalled(Object o) {
        Monitor m = MONITORS.get(o);
        if (m != null) {
            m.queue.originalSignalled();
        }
    }

    private static Monitor monitor(Object o) {
        if (o == null) {
            throw new NullPointerException();
        }
        // A run has its own copies of collections and arrays, but the production threads that it has to
        // exclude and to wake up use the monitor of the original.
        Object real = PilotUtil.isDryRun() ? State.original(o) : o;
        return MONITORS.computeIfAbsent(real, () -> new Monitor(real));
    }

    /**
     * Java has no isLocked() for monitors. On JDK 8, a tryMonitorEnter followed by an immediate exit is
     * used instead. On JDK 9 and later, monitors are treated as free, and conflicts are detected by
     * originalEntered().
     */
    private static boolean heldByProduction(Object o) {
        if (o == null || TRY_ENTER == null || Thread.holdsLock(o)) {
            return false;
        }
        try {
            if (!(boolean) TRY_ENTER.invokeExact(o)) {
                return true;
            }
            EXIT.invokeExact(o);
            return false;
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Throwable e) {
            throw new IllegalStateException(e);
        }
    }

    /** Looked up reflectively because JDK 9 and later compile without these methods. */
    private static MethodHandle unsafe(String name, Class<?> result) {
        try {
            Class<?> type = Class.forName("sun.misc.Unsafe");
            Field f = type.getDeclaredField("theUnsafe");
            f.setAccessible(true);
            return MethodHandles.publicLookup()
                    .findVirtual(type, name, MethodType.methodType(result, Object.class)).bindTo(f.get(null));
        } catch (ReflectiveOperationException | RuntimeException e) {
            return null;
        }
    }
}
