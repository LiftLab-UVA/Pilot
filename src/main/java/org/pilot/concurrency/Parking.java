package org.pilot.concurrency;

import org.pilot.PilotUtil;
import org.pilot.WeakIdentityMap;
import org.pilot.trace.Recording;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Replaces LockSupport.park() and unpark(). If a phantom thread unparks a production thread, that
 * thread is not woken. It is micro-forked at the position where it is parked, or when it parks the
 * next time.
 */
public final class Parking {
    private static final class Place {
        final PhantomWaitQueue waiters = new PhantomWaitQueue();
        /** The runs in which the thread was unparked and has not parked since. */
        final Set<Integer> permits = ConcurrentHashMap.newKeySet();
    }

    private static final WeakIdentityMap<Thread, Place> PLACES = new WeakIdentityMap<>();

    static {
        ThreadManager.onCleanup(id -> PLACES.forEachKey(t -> PLACES.get((Thread) t).permits.remove(id)));
    }

    private Parking() {
    }

    private static Place of(Thread t) {
        return PLACES.computeIfAbsent(t, Place::new);
    }

    /** Production side: before the calling thread parks. */
    public static Object enter() {
        return of(Thread.currentThread()).waiters.enterOriginal();
    }

    public static void leave(Object node) {
        of(Thread.currentThread()).waiters.leave((PhantomWaitQueue.Node) node);
    }

    /** Production side: before the calling thread unparks t. */
    public static void originalUnparks(Thread t) {
        if (t != null && Recording.isRecorded()) {
            of(t).waiters.originalWakes(false);
        }
    }

    /** Phantom side. Like the original, it returns at once if the thread is interrupted. */
    public static void park(long nanos) {
        PilotRuns.checkAborted();
        if (Checkpoint.takeWakeup() != null || nanos <= 0) {
            return;
        }
        Place p = of(Thread.currentThread());
        PhantomWaitQueue.Node n = p.waiters.enterPhantom();
        if (p.permits.remove(PilotUtil.getPilotID())) {
            p.waiters.leave(n);
            return;
        }
        try {
            p.waiters.park(n, p.waiters.signalEpoch(), nanos, true);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /**
     * Phantom side.
     *
     * @param inRun whether t belongs to the run; otherwise the run has not forked it yet
     */
    public static void unpark(Thread t, boolean inRun) {
        Place p = of(t);
        if (!inRun) {
            p.waiters.signal();
            return;
        }
        int pilotId = PilotUtil.getPilotID();
        p.permits.add(pilotId);
        if (p.waiters.signal()) {
            p.permits.remove(pilotId);
        }
    }
}
