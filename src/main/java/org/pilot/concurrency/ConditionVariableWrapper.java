package org.pilot.concurrency;

import org.pilot.PilotUtil;

import java.util.Date;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.function.IntSupplier;

/** Condition of a wrapped lock. Phantom threads never touch the real condition. */
public class ConditionVariableWrapper implements Condition {
    private final Condition delegate;
    private final PhantomGate gate;
    private final IntSupplier holds;
    private final Runnable beforeWait;
    private final Runnable afterWait;
    private final PhantomWaitQueue queue = new PhantomWaitQueue();

    /** @param holds how often the calling production thread holds the lock */
    ConditionVariableWrapper(Condition delegate, PhantomGate gate, IntSupplier holds) {
        this(delegate, gate, holds, () -> { }, () -> { });
    }

    /** beforeWait and afterWait run with the real lock held, before and after a production wait. */
    ConditionVariableWrapper(Condition delegate, PhantomGate gate, IntSupplier holds,
                             Runnable beforeWait, Runnable afterWait) {
        this.delegate = delegate;
        this.gate = gate;
        this.holds = holds;
        this.beforeWait = beforeWait;
        this.afterWait = afterWait;
    }

    static Condition unwrap(Condition c) {
        return c instanceof ConditionVariableWrapper ? ((ConditionVariableWrapper) c).delegate : c;
    }

    private interface RealWait<T> {
        T run() throws InterruptedException;
    }

    private <T> T original(RealWait<T> wait) throws InterruptedException {
        ServiceThreads.holds(holds.getAsInt());
        PhantomWaitQueue.Node n = queue.enterOriginal();
        beforeWait.run();
        try {
            return wait.run();
        } finally {
            queue.leave(n);
            afterWait.run();
            gate.checkConflict("re-acquired after a condition wait");
        }
    }

    private boolean phantom(long nanos, boolean interruptible) throws InterruptedException {
        Checkpoint.Wakeup w = Checkpoint.takeWakeup();
        if (w != null) {
            // This thread was forked from a thread that is blocked at this wait and owns the lock
            // afterwards. The fast-forwarded frames did not acquire the lock.
            gate.enterAfterWait(Math.max(1, w.holds.getAsInt()));
            return w.signalled;
        }
        if (!gate.heldByCurrentThread()) {
            if (!Checkpoint.isForked()) {
                throw new IllegalMonitorStateException();
            }
            gate.enter(); // the original has left the section in the meantime
        }
        PhantomWaitQueue.Node n = queue.enterPhantom();
        long epoch = queue.signalEpoch();
        int holds = gate.exitAll();
        try {
            return queue.park(n, epoch, nanos, interruptible);
        } finally {
            gate.enterAll(holds);
        }
    }

    @Override
    public void await() throws InterruptedException {
        if (PilotUtil.isDryRun()) {
            phantom(PhantomGate.FOREVER, true);
        } else {
            original(() -> {
                delegate.await();
                return null;
            });
        }
    }

    @Override
    public void awaitUninterruptibly() {
        try {
            if (PilotUtil.isDryRun()) {
                phantom(PhantomGate.FOREVER, false);
            } else {
                original(() -> {
                    delegate.awaitUninterruptibly();
                    return null;
                });
            }
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    @Override
    public long awaitNanos(long nanos) throws InterruptedException {
        if (!PilotUtil.isDryRun()) {
            return original(() -> delegate.awaitNanos(nanos));
        }
        long start = System.nanoTime();
        boolean signalled = phantom(Math.max(0, nanos), true);
        long left = nanos - (System.nanoTime() - start);
        return signalled ? left : Math.min(left, 0);
    }

    @Override
    public boolean await(long time, TimeUnit unit) throws InterruptedException {
        if (!PilotUtil.isDryRun()) {
            return original(() -> delegate.await(time, unit));
        }
        return phantom(Math.max(0, unit.toNanos(time)), true);
    }

    @Override
    public boolean awaitUntil(Date deadline) throws InterruptedException {
        if (!PilotUtil.isDryRun()) {
            return original(() -> delegate.awaitUntil(deadline));
        }
        long millis = Math.max(0, deadline.getTime() - System.currentTimeMillis());
        return phantom(TimeUnit.MILLISECONDS.toNanos(millis), true);
    }

    @Override
    public void signal() {
        if (PilotUtil.isDryRun()) {
            queue.signal();
        } else {
            queue.originalWakes(false);
            delegate.signal();
            queue.originalSignalled();
        }
    }

    @Override
    public void signalAll() {
        if (PilotUtil.isDryRun()) {
            queue.signalAll();
        } else {
            queue.originalWakes(true);
            delegate.signalAll();
            queue.originalSignalled();
        }
    }
}
