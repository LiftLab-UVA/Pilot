package org.pilot.concurrency;

import org.pilot.PilotUtil;
import org.pilot.WeakIdentityMap;
import org.pilot.trace.Recording;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.TimeUnit;

/** Threads that wait at blocking queues and futures, see PilotQueues and PilotExecutors. */
public final class QueueWaiters {
    /** Waiters per queue; the original and the copies of the runs share one entry. */
    private static final WeakIdentityMap<Object, PhantomWaitQueue> WAITERS = new WeakIdentityMap<>();
    private static final long HANDOVER_MILLIS = 2_000;

    private QueueWaiters() {
    }

    private static PhantomWaitQueue waiters(Object queue) {
        return WAITERS.computeIfAbsent(queue, PhantomWaitQueue::new);
    }

    /** Called when a run copies a queue. */
    public static void copied(Object original, Object copy) {
        WAITERS.put(copy, waiters(original));
    }

    public static Object enter(Object queue) {
        return waiters(queue).enterOriginal();
    }

    public static void leave(Object queue, Object node) {
        waiters(queue).leave((PhantomWaitQueue.Node) node);
    }

    public static void added(Object queue) {
        if (PilotUtil.isDryRun()) {
            waiters(queue).signal();
        }
    }

    /** Before a thread of production adds an element. */
    public static void originalAdds(Object queue) {
        if (Recording.isRecorded()) {
            waiters(queue).originalWakes(false);
        }
    }

    /** Called when a phantom thread has completed a future: wakes all threads that wait for it. */
    public static void changed(Object future) {
        if (PilotUtil.isDryRun()) {
            waiters(future).signalAll();
        }
    }

    /** For a wait that can simply be repeated in a forked thread. */
    public static void resumed() {
        Checkpoint.takeWakeup();
    }

    /**
     * For a queue without capacity, where a producer needs a waiting consumer. A phantom producer wakes
     * one first.
     *
     * @return how long an offer may have to wait for that consumer to arrive, in nanoseconds
     */
    public static long announce(SynchronousQueue<?> queue) {
        return waiters(queue).signal() ? TimeUnit.MILLISECONDS.toNanos(HANDOVER_MILLIS) : 0;
    }

    private static <T> T poll(BlockingQueue<T> q) throws InterruptedException {
        return q instanceof SynchronousQueue ? q.poll(1, TimeUnit.MILLISECONDS) : q.poll();
    }

    /** Phantom side. */
    public static <T> T poll(BlockingQueue<T> q, long nanos) throws InterruptedException {
        Checkpoint.Wakeup w = Checkpoint.takeWakeup();
        if (w != null && !w.signalled) {
            return q.poll();
        }
        PhantomWaitQueue waiters = waiters(q);
        long deadline = nanos == PhantomGate.FOREVER ? nanos : System.nanoTime() + Math.max(0, nanos);
        while (true) {
            PhantomWaitQueue.Node n = waiters.enterPhantom();
            long epoch = waiters.signalEpoch();
            T t = poll(q);
            if (t != null) {
                waiters.leave(n);
                return t;
            }
            long left = deadline == PhantomGate.FOREVER ? deadline : deadline - System.nanoTime();
            if (!waiters.park(n, epoch, left, true)) {
                return q.poll();
            }
        }
    }
}
