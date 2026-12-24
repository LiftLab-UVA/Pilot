package org.pilot.concurrency;

import org.pilot.PilotUtil;

import java.util.Collection;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantLock;

/** Wraps an exclusive Lock whose state cannot be queried. */
public class LockWrapper implements Lock {
    private final Lock delegate;
    /** Production hold count; written only by the thread that owns delegate. */
    private final AtomicInteger holds = new AtomicInteger();
    /** The production thread that has locked it last. It holds the lock if holds is not 0. */
    private volatile Thread owner;
    private final ReentrantLock phantomSide = new ReentrantLock(true);
    private final PhantomGate gate =
            new PhantomGate(phantomSide, phantomSide::getHoldCount, new Real());

    public LockWrapper(Lock delegate) {
        this.delegate = delegate;
    }

    private final class Real implements PhantomGate.RealLock {
        @Override
        public boolean isHeld(Collection<Fork> heirs) {
            Thread o = owner;
            return holds.get() > 0 && heirs.stream().noneMatch(f -> f.original == o);
        }

        @Override
        public int holds(Fork f) {
            return owner == f.original ? holds.get() : 0;
        }
    }

    private void acquired() {
        owner = Thread.currentThread();
        holds.incrementAndGet();
        gate.checkConflict(delegate.getClass().getName());
    }

    @Override
    public void lock() {
        if (PilotUtil.isDryRun()) {
            gate.enter();
        } else {
            delegate.lock();
            acquired();
        }
    }

    @Override
    public void lockInterruptibly() throws InterruptedException {
        if (PilotUtil.isDryRun()) {
            gate.enterInterruptibly();
        } else {
            delegate.lockInterruptibly();
            acquired();
        }
    }

    @Override
    public boolean tryLock() {
        if (PilotUtil.isDryRun()) {
            return gate.tryEnter();
        }
        boolean locked = delegate.tryLock();
        if (locked) {
            acquired();
        }
        return locked;
    }

    @Override
    public boolean tryLock(long timeout, TimeUnit unit) throws InterruptedException {
        if (PilotUtil.isDryRun()) {
            return gate.tryEnter(unit.toNanos(timeout));
        }
        boolean locked = delegate.tryLock(timeout, unit);
        if (locked) {
            acquired();
        }
        return locked;
    }

    @Override
    public void unlock() {
        if (PilotUtil.isDryRun()) {
            gate.release();
            return;
        }
        // Only the owner may change holds, so it is decremented before the release, and restored if the
        // release fails.
        holds.decrementAndGet();
        boolean released = false;
        try {
            delegate.unlock();
            released = true;
        } finally {
            if (!released) {
                holds.incrementAndGet();
            }
        }
    }

    @Override
    public Condition newCondition() {
        // A wait releases all holds of the owner. The count is kept on the waiting thread.
        ThreadLocal<Integer> saved = new ThreadLocal<>();
        return new ConditionVariableWrapper(delegate.newCondition(), gate, holds::get,
                () -> saved.set(holds.getAndSet(0)),
                () -> {
                    owner = Thread.currentThread();
                    holds.set(saved.get());
                    saved.remove();
                });
    }
}
