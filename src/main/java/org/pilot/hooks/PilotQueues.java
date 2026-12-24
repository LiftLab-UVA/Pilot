package org.pilot.hooks;

import org.pilot.PilotUtil;
import org.pilot.concurrency.QueueWaiters;

import java.util.concurrent.BlockingQueue;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.TimeUnit;

/**
 * Blocking queues for communication between threads. A phantom thread adds elements to the copy of
 * the queue in its run. If a production consumer waits at the original, it is micro-forked and
 * takes the element from the copy.
 */
public final class PilotQueues {
    private PilotQueues() {
    }

    public static <T> T take(BlockingQueue<T> q) throws InterruptedException {
        if (PilotUtil.isDryRun()) {
            T t;
            while ((t = QueueWaiters.poll(q, Long.MAX_VALUE)) == null) {
                // woken without an element
            }
            return t;
        }
        Object n = QueueWaiters.enter(q);
        try {
            return q.take();
        } finally {
            QueueWaiters.leave(q, n);
        }
    }

    public static <T> T poll(BlockingQueue<T> q, long time, TimeUnit unit) throws InterruptedException {
        if (PilotUtil.isDryRun()) {
            return QueueWaiters.poll(q, unit.toNanos(time));
        }
        Object n = QueueWaiters.enter(q);
        try {
            return q.poll(time, unit);
        } finally {
            QueueWaiters.leave(q, n);
        }
    }

    public static <T> void put(BlockingQueue<T> q, T t) throws InterruptedException {
        if (PilotUtil.isDryRun() && q instanceof SynchronousQueue) {
            QueueWaiters.announce((SynchronousQueue<?>) q);
            q.put(t);
            return;
        }
        QueueWaiters.originalAdds(q);
        q.put(t);
        QueueWaiters.added(q);
    }

    public static <T> boolean offer(BlockingQueue<T> q, T t) {
        if (PilotUtil.isDryRun() && q instanceof SynchronousQueue) {
            try {
                return q.offer(t, QueueWaiters.announce((SynchronousQueue<?>) q), TimeUnit.NANOSECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return false;
            }
        }
        QueueWaiters.originalAdds(q);
        boolean added = q.offer(t);
        QueueWaiters.added(q);
        return added;
    }

    public static <T> boolean offer(BlockingQueue<T> q, T t, long time, TimeUnit unit) throws InterruptedException {
        if (PilotUtil.isDryRun() && q instanceof SynchronousQueue) {
            QueueWaiters.announce((SynchronousQueue<?>) q);
        }
        QueueWaiters.originalAdds(q);
        boolean added = q.offer(t, time, unit);
        QueueWaiters.added(q);
        return added;
    }

    public static <T> boolean add(BlockingQueue<T> q, T t) {
        QueueWaiters.originalAdds(q);
        boolean added = q.add(t);
        QueueWaiters.added(q);
        return added;
    }
}
