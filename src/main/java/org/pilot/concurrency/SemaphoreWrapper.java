package org.pilot.concurrency;

import org.pilot.PilotUtil;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Drop-in replacement for Semaphore. Permits that a pilot run acquires or releases are counted per
 * run and never reach the real semaphore. A phantom thread sees the real permits minus those of its
 * run.
 */
public class SemaphoreWrapper extends Semaphore {
    private final transient Map<Integer, AtomicInteger> taken = new ConcurrentHashMap<>();
    private final transient PhantomWaitQueue queue = new PhantomWaitQueue();

    public SemaphoreWrapper(int permits) {
        super(permits);
    }

    public SemaphoreWrapper(int permits, boolean fair) {
        super(permits, fair);
    }

    private interface RealAcquire {
        boolean run() throws InterruptedException;
    }

    private boolean original(RealAcquire acquire) throws InterruptedException {
        PhantomWaitQueue.Node n = queue.enterOriginal();
        try {
            return acquire.run();
        } finally {
            queue.leave(n);
        }
    }

    private AtomicInteger mine() {
        return taken.computeIfAbsent(PilotUtil.getPilotID(), k -> {
            // Removes the entries of earlier runs.
            Background.run(() -> taken.keySet().removeIf(PilotRuns::isAborted));
            return new AtomicInteger();
        });
    }

    private boolean take(int permits) {
        AtomicInteger t = mine();
        while (true) {
            int before = t.get();
            if (super.availablePermits() - before < permits) {
                return false;
            }
            if (t.compareAndSet(before, before + permits)) {
                return true;
            }
        }
    }

    private boolean phantom(int permits, long nanos, boolean interruptible) throws InterruptedException {
        if (permits < 0) {
            throw new IllegalArgumentException();
        }
        Checkpoint.takeWakeup();
        long deadline = nanos == PhantomGate.FOREVER ? nanos : System.nanoTime() + nanos;
        while (true) {
            PhantomWaitQueue.Node n = queue.enterPhantom();
            long epoch = queue.signalEpoch();
            if (take(permits)) {
                queue.leave(n);
                return true;
            }
            long left = deadline == PhantomGate.FOREVER ? deadline : deadline - System.nanoTime();
            if (!queue.park(n, epoch, left, interruptible)) {
                return take(permits);
            }
        }
    }

    @Override
    public void acquire() throws InterruptedException {
        acquire(1);
    }

    @Override
    public void acquire(int permits) throws InterruptedException {
        if (PilotUtil.isDryRun()) {
            phantom(permits, PhantomGate.FOREVER, true);
        } else if (Thread.interrupted()) {
            throw new InterruptedException();
        } else if (!super.tryAcquire(permits)) {
            original(() -> {
                super.acquire(permits);
                return true;
            });
        }
    }

    @Override
    public void acquireUninterruptibly() {
        acquireUninterruptibly(1);
    }

    @Override
    public void acquireUninterruptibly(int permits) {
        try {
            if (PilotUtil.isDryRun()) {
                phantom(permits, PhantomGate.FOREVER, false);
            } else {
                original(() -> {
                    super.acquireUninterruptibly(permits);
                    return true;
                });
            }
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    @Override
    public boolean tryAcquire() {
        return tryAcquire(1);
    }

    @Override
    public boolean tryAcquire(int permits) {
        return PilotUtil.isDryRun() ? take(permits) : super.tryAcquire(permits);
    }

    @Override
    public boolean tryAcquire(long timeout, TimeUnit unit) throws InterruptedException {
        return tryAcquire(1, timeout, unit);
    }

    @Override
    public boolean tryAcquire(int permits, long timeout, TimeUnit unit) throws InterruptedException {
        return PilotUtil.isDryRun() ? phantom(permits, Math.max(0, unit.toNanos(timeout)), true)
                : original(() -> super.tryAcquire(permits, timeout, unit));
    }

    @Override
    public void release() {
        release(1);
    }

    @Override
    public void release(int permits) {
        if (PilotUtil.isDryRun()) {
            if (permits < 0) {
                throw new IllegalArgumentException();
            }
            mine().addAndGet(-permits);
            queue.signalAll();
        } else {
            queue.originalWakes(true);
            super.release(permits);
            queue.originalSignalled();
        }
    }

    @Override
    public int availablePermits() {
        return super.availablePermits() - (PilotUtil.isDryRun() ? mine().get() : 0);
    }

    @Override
    public int drainPermits() {
        if (!PilotUtil.isDryRun()) {
            return super.drainPermits();
        }
        while (true) {
            int n = Math.max(0, availablePermits());
            if (take(n)) {
                return n;
            }
        }
    }

    @Override
    protected void reducePermits(int reduction) {
        if (PilotUtil.isDryRun()) {
            mine().addAndGet(reduction);
        } else {
            super.reducePermits(reduction);
        }
    }

    private Object readResolve() {
        return new SemaphoreWrapper(super.availablePermits(), isFair());
    }
}
