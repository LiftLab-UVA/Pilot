package org.pilot.concurrency;

import org.pilot.PilotUtil;

import java.util.Collection;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Drop-in replacement for ReentrantLock. It extends the class, so the engine can replace "new
 * ReentrantLock()" without changing field or parameter types. The inherited state is the real lock.
 * Phantom threads only use the gate.
 */
public class ReentrantLockWrapper extends ReentrantLock {
    private final transient ReentrantLock phantomSide = new ReentrantLock(true);
    private final transient PhantomGate gate =
            new PhantomGate(phantomSide, phantomSide::getHoldCount, new Real());

    public ReentrantLockWrapper() {
    }

    private final class Real implements PhantomGate.RealLock {
        @Override
        public boolean isHeld(Collection<Fork> heirs) {
            Thread owner = getOwner();
            return ReentrantLockWrapper.super.isLocked() && heirs.stream().noneMatch(f -> f.original == owner);
        }

        @Override
        public int holds(Fork f) {
            return getOwner() == f.original ? LockState.holds(ReentrantLockWrapper.this) : 0;
        }
    }

    public ReentrantLockWrapper(boolean fair) {
        super(fair);
    }

    @Override
    public void lock() {
        if (PilotUtil.isDryRun()) {
            gate.enter();
        } else {
            super.lock();
            gate.checkConflict("ReentrantLock");
        }
    }

    @Override
    public void lockInterruptibly() throws InterruptedException {
        if (PilotUtil.isDryRun()) {
            gate.enterInterruptibly();
        } else {
            super.lockInterruptibly();
            gate.checkConflict("ReentrantLock");
        }
    }

    @Override
    public boolean tryLock() {
        if (PilotUtil.isDryRun()) {
            return gate.tryEnter();
        }
        boolean locked = super.tryLock();
        if (locked) {
            gate.checkConflict("ReentrantLock");
        }
        return locked;
    }

    @Override
    public boolean tryLock(long timeout, TimeUnit unit) throws InterruptedException {
        if (PilotUtil.isDryRun()) {
            return gate.tryEnter(unit.toNanos(timeout));
        }
        boolean locked = super.tryLock(timeout, unit);
        if (locked) {
            gate.checkConflict("ReentrantLock");
        }
        return locked;
    }

    @Override
    public void unlock() {
        if (PilotUtil.isDryRun()) {
            gate.release();
        } else {
            super.unlock();
        }
    }

    @Override
    public Condition newCondition() {
        return new ConditionVariableWrapper(super.newCondition(), gate, super::getHoldCount);
    }

    @Override
    public boolean isHeldByCurrentThread() {
        return PilotUtil.isDryRun() ? gate.heldByCurrentThread() : super.isHeldByCurrentThread();
    }

    @Override
    public int getHoldCount() {
        return PilotUtil.isDryRun() ? gate.holdCount() : super.getHoldCount();
    }

    @Override
    public boolean hasWaiters(Condition c) {
        return super.hasWaiters(ConditionVariableWrapper.unwrap(c));
    }

    @Override
    public int getWaitQueueLength(Condition c) {
        return super.getWaitQueueLength(ConditionVariableWrapper.unwrap(c));
    }

    @Override
    protected Collection<Thread> getWaitingThreads(Condition c) {
        return super.getWaitingThreads(ConditionVariableWrapper.unwrap(c));
    }

    /** The gate is not serialized; a deserialized lock is free. */
    private Object readResolve() {
        return new ReentrantLockWrapper(isFair());
    }

    @Override
    public boolean isLocked() {
        return super.isLocked() || (PilotUtil.isDryRun() && phantomSide.isLocked());
    }
}
