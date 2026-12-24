package org.pilot.concurrency;

import io.opentelemetry.context.Context;
import org.pilot.PilotUtil;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Drop-in replacement for CountDownLatch. Count-downs of a pilot run are kept per run and never
 * reach the real latch. A phantom thread sees the real count minus the count-downs of its own run.
 */
public class CountDownLatchWrapper extends CountDownLatch {
    private static final class Downs {
        final AtomicLong count = new AtomicLong();
        /** The context of the last count-down. */
        volatile Context ctx;
    }

    private final Map<Integer, Downs> pilotDowns = new ConcurrentHashMap<>();
    private final PhantomWaitQueue queue = new PhantomWaitQueue();

    public CountDownLatchWrapper(int count) {
        super(count);
    }

    @Override
    public long getCount() {
        long real = super.getCount();
        if (!PilotUtil.isDryRun()) {
            return real;
        }
        Downs downs = pilotDowns.get(PilotUtil.getPilotID());
        return Math.max(0, real - (downs == null ? 0 : downs.count.get()));
    }

    @Override
    public void countDown() {
        if (!PilotUtil.isDryRun()) {
            if (super.getCount() == 1) {
                queue.originalWakes(true);
            }
            super.countDown();
            queue.originalSignalled();
            openForRuns();
            return;
        }
        Downs downs = pilotDowns.computeIfAbsent(PilotUtil.getPilotID(), k -> {
            // Removes the entries of earlier runs.
            Background.run(() -> pilotDowns.keySet().removeIf(PilotRuns::isAborted));
            return new Downs();
        });
        downs.ctx = Context.current();
        downs.count.incrementAndGet();
        if (getCount() == 0) {
            queue.signalAll();
        }
    }

    /**
     * Production side: after a count-down of production, the latch may be open for a run although it is
     * not open for production.
     */
    private void openForRuns() {
        if (pilotDowns.isEmpty()) {
            return;
        }
        long real = super.getCount();
        pilotDowns.forEach((id, downs) -> {
            if (real > 0 && real <= downs.count.get() && !PilotRuns.isAborted(id)) {
                Background.run(downs.ctx.wrap(queue::signalAll));
            }
        });
    }

    @Override
    public void await() throws InterruptedException {
        if (PilotUtil.isDryRun()) {
            phantomAwait(PhantomGate.FOREVER);
            return;
        }
        PhantomWaitQueue.Node n = queue.enterOriginal();
        openForRuns();
        try {
            super.await();
        } finally {
            queue.leave(n);
        }
    }

    @Override
    public boolean await(long timeout, TimeUnit unit) throws InterruptedException {
        if (PilotUtil.isDryRun()) {
            return phantomAwait(Math.max(0, unit.toNanos(timeout)));
        }
        PhantomWaitQueue.Node n = queue.enterOriginal();
        openForRuns();
        try {
            return super.await(timeout, unit);
        } finally {
            queue.leave(n);
        }
    }

    private boolean phantomAwait(long nanos) throws InterruptedException {
        Checkpoint.Wakeup w = Checkpoint.takeWakeup();
        if (w != null) {
            return w.signalled || getCount() == 0;
        }
        long deadline = nanos == PhantomGate.FOREVER ? nanos : System.nanoTime() + nanos;
        while (true) {
            PhantomWaitQueue.Node n = queue.enterPhantom();
            long epoch = queue.signalEpoch();
            if (getCount() == 0) {
                queue.leave(n);
                return true;
            }
            long left = deadline == PhantomGate.FOREVER ? deadline : deadline - System.nanoTime();
            if (!queue.park(n, epoch, left, true)) {
                return getCount() == 0;
            }
        }
    }
}
