package org.pilot.concurrency;

import org.pilot.PilotUtil;

import java.util.Collection;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/** Drop-in replacement for ReentrantReadWriteLock; see ReentrantLockWrapper. */
public class ReentrantReadWriteLockWrapper extends ReentrantReadWriteLock {
    private final transient ReentrantReadWriteLock phantomSide = new ReentrantReadWriteLock(true);
    private final transient PhantomGate readGate = new PhantomGate(
            phantomSide.readLock(), phantomSide::getReadHoldCount, new RealRead());
    private final transient PhantomGate writeGate = new PhantomGate(
            phantomSide.writeLock(), phantomSide::getWriteHoldCount, new RealWrite());
    private final transient PhantomReadLock reader = new PhantomReadLock(this);
    private final transient PhantomWriteLock writer = new PhantomWriteLock(this);

    public ReentrantReadWriteLockWrapper() {
        PhantomGate.group(writeGate, readGate);
    }

    public ReentrantReadWriteLockWrapper(boolean fair) {
        super(fair);
        PhantomGate.group(writeGate, readGate);
    }

    private boolean isWrittenByProduction(Collection<Fork> heirs) {
        Thread owner = getOwner();
        return super.isWriteLocked() && heirs.stream().noneMatch(f -> f.original == owner);
    }

    private final class RealRead implements PhantomGate.RealLock {
        @Override
        public boolean isHeld(Collection<Fork> heirs) {
            return isWrittenByProduction(Fork.heirs(MicroFork.of(PilotUtil.getPilotID()), writeGate));
        }

        @Override
        public int holds(Fork f) {
            return LockState.readHolds(ReentrantReadWriteLockWrapper.this, f.original);
        }
    }

    private final class RealWrite implements PhantomGate.RealLock {
        @Override
        public boolean isHeld(Collection<Fork> heirs) {
            int readers = ReentrantReadWriteLockWrapper.super.getReadLockCount();
            if (readers > 0) {
                for (Fork f : Fork.heirs(MicroFork.of(PilotUtil.getPilotID()), readGate)) {
                    readers -= readGate.realHolds(f);
                }
            }
            return readers > 0 || isWrittenByProduction(heirs);
        }

        @Override
        public int holds(Fork f) {
            return getOwner() == f.original ? LockState.writeHolds(ReentrantReadWriteLockWrapper.this) : 0;
        }
    }

    @Override
    public ReadLock readLock() {
        return reader;
    }

    @Override
    public WriteLock writeLock() {
        return writer;
    }

    @Override
    public boolean isWriteLockedByCurrentThread() {
        return writeGate.heldByCurrentThread() || super.isWriteLockedByCurrentThread();
    }

    @Override
    public int getWriteHoldCount() {
        return writeGate.heldByCurrentThread() ? writeGate.holdCount() : super.getWriteHoldCount();
    }

    @Override
    public int getReadHoldCount() {
        return readGate.heldByCurrentThread() ? readGate.holdCount() : super.getReadHoldCount();
    }

    private static final class PhantomReadLock extends ReadLock {
        private final transient ReentrantReadWriteLockWrapper owner;

        PhantomReadLock(ReentrantReadWriteLockWrapper owner) {
            super(owner);
            this.owner = owner;
        }

        private void acquired() {
            owner.writeGate.checkConflict("ReentrantReadWriteLock (read)");
        }

        @Override
        public void lock() {
            if (PilotUtil.isDryRun()) {
                owner.readGate.enter();
            } else {
                super.lock();
                acquired();
            }
        }

        @Override
        public void lockInterruptibly() throws InterruptedException {
            if (PilotUtil.isDryRun()) {
                owner.readGate.enterInterruptibly();
            } else {
                super.lockInterruptibly();
                acquired();
            }
        }

        @Override
        public boolean tryLock() {
            if (PilotUtil.isDryRun()) {
                return owner.readGate.tryEnter();
            }
            boolean locked = super.tryLock();
            if (locked) {
                acquired();
            }
            return locked;
        }

        @Override
        public boolean tryLock(long timeout, TimeUnit unit) throws InterruptedException {
            if (PilotUtil.isDryRun()) {
                return owner.readGate.tryEnter(unit.toNanos(timeout));
            }
            boolean locked = super.tryLock(timeout, unit);
            if (locked) {
                acquired();
            }
            return locked;
        }

        @Override
        public void unlock() {
            if (PilotUtil.isDryRun()) {
                owner.readGate.release();
            } else {
                super.unlock();
            }
        }
    }

    private static final class PhantomWriteLock extends WriteLock {
        private final transient ReentrantReadWriteLockWrapper owner;

        PhantomWriteLock(ReentrantReadWriteLockWrapper owner) {
            super(owner);
            this.owner = owner;
        }

        private void acquired() {
            owner.writeGate.checkConflict("ReentrantReadWriteLock (write)");
            owner.readGate.checkConflict("ReentrantReadWriteLock (write)");
        }

        @Override
        public void lock() {
            if (PilotUtil.isDryRun()) {
                owner.writeGate.enter();
            } else {
                super.lock();
                acquired();
            }
        }

        @Override
        public void lockInterruptibly() throws InterruptedException {
            if (PilotUtil.isDryRun()) {
                owner.writeGate.enterInterruptibly();
            } else {
                super.lockInterruptibly();
                acquired();
            }
        }

        @Override
        public boolean tryLock() {
            if (PilotUtil.isDryRun()) {
                return owner.writeGate.tryEnter();
            }
            boolean locked = super.tryLock();
            if (locked) {
                acquired();
            }
            return locked;
        }

        @Override
        public boolean tryLock(long timeout, TimeUnit unit) throws InterruptedException {
            if (PilotUtil.isDryRun()) {
                return owner.writeGate.tryEnter(unit.toNanos(timeout));
            }
            boolean locked = super.tryLock(timeout, unit);
            if (locked) {
                acquired();
            }
            return locked;
        }

        @Override
        public void unlock() {
            if (PilotUtil.isDryRun()) {
                owner.writeGate.release();
            } else {
                super.unlock();
            }
        }

        @Override
        public Condition newCondition() {
            return new ConditionVariableWrapper(super.newCondition(), owner.writeGate,
                    super::getHoldCount);
        }

        @Override
        public boolean isHeldByCurrentThread() {
            return PilotUtil.isDryRun() ? owner.writeGate.heldByCurrentThread() : super.isHeldByCurrentThread();
        }

        @Override
        public int getHoldCount() {
            return PilotUtil.isDryRun() ? owner.writeGate.holdCount() : super.getHoldCount();
        }
    }
}
