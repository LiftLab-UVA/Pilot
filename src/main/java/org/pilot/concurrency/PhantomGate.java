package org.pilot.concurrency;

import org.pilot.PilotUtil;

import java.util.ArrayList;
import java.util.Collection;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.LockSupport;
import java.util.function.IntSupplier;

/**
 * Speculative locking (paper section 4.2.2 and Algorithm 1) for one lock.
 *
 * Phantom threads exclude each other with a private lock that production threads never use, and
 * then wait until no production thread holds the real lock. They never acquire the real lock, so
 * they cannot delay production.
 *
 * If a production thread acquires the real lock while a phantom thread is in its critical section,
 * the conflict is recorded. The run continues while the phantom thread only uses state that it has
 * already copied, because production cannot change the copies. It is aborted when the phantom
 * thread copies more state in the same section, because that state could be partially updated
 * (checkSnapshot).
 *
 * No conflict is missed: a phantom thread sets "active" before it reads the state of the real lock,
 * and a production thread acquires the real lock before it reads "active".
 */
final class PhantomGate {
    private static final long POLL_NANOS = TimeUnit.MICROSECONDS.toNanos(200);
    static final long FOREVER = Long.MAX_VALUE;

    /** The operations of a gate on the real lock. */
    interface RealLock {
        /**
         * Whether a production thread holds the lock in a conflicting mode.
         *
         * @param heirs micro-forked threads that have taken over the lock from their originals; the
         *              holds of these originals are ignored
         */
        boolean isHeld(Collection<Fork> heirs);

        /** How often the original of f holds the lock in the mode of this gate. */
        int holds(Fork f);

        /** Whether the pilot code itself enters the locks again that the original has entered. */
        default boolean isEnteredAgain() {
            return false;
        }
    }

    private final Lock phantomSide;
    private final IntSupplier phantomHolds;
    private final RealLock real;
    /** Gates of the same lock, which a fork inherits together: write before read. */
    private PhantomGate[] group = {this};

    private final AtomicInteger active = new AtomicInteger();
    /** Number of times that production has entered while a phantom thread was inside. */
    private final AtomicInteger conflicts = new AtomicInteger();
    private volatile String lastConflict;

    /** Gates that the thread holds, with the number of conflicts when it entered. */
    private static final ThreadLocal<Map<PhantomGate, Integer>> HELD = ThreadLocal.withInitial(IdentityHashMap::new);

    /**
     * @param phantomSide  private lock, reentrant
     * @param phantomHolds hold count of the current thread on phantomSide
     */
    PhantomGate(Lock phantomSide, IntSupplier phantomHolds, RealLock real) {
        this.phantomSide = phantomSide;
        this.phantomHolds = phantomHolds;
        this.real = real;
    }

    int realHolds(Fork f) {
        return real.holds(f);
    }

    static void group(PhantomGate write, PhantomGate read) {
        write.group = new PhantomGate[]{write, read};
        read.group = write.group;
    }

    boolean heldByCurrentThread() {
        return holdCount() > 0;
    }

    int holdCount() {
        inherit();
        return phantomHolds.getAsInt();
    }

    /** A micro-forked thread takes over what its original holds, see {@link Fork}. */
    private void inherit() {
        Fork f = Checkpoint.fork();
        if (f == null || f.hasUsed(this) || real.isEnteredAgain()) {
            return;
        }
        for (PhantomGate g : group) {
            int holds = f.isInPlace() ? g.real.holds(f) : 0;
            // The gate is free, but another thread may be in the middle of a failing attempt to enter.
            for (int i = 0; i < holds; i++) {
                g.phantomSide.lock();
            }
            if (holds > 0) {
                g.active.incrementAndGet();
                HELD.get().put(g, g.conflicts.get());
            }
            f.use(g, holds > 0);
        }
    }

    /**
     * For a fork whose original waits for a condition of this lock, and therefore does not hold it:
     * enters as often as the original does after the wait.
     */
    void enterAfterWait(int holds) {
        Fork f = Checkpoint.fork();
        for (PhantomGate g : group) {
            f.use(g, false);
        }
        enterAll(holds);
    }

    void enter() {
        boolean interrupted = false;
        try {
            while (true) {
                try {
                    acquire(FOREVER);
                    return;
                } catch (InterruptedException e) {
                    // An abort interrupts phantom threads; acquire() turns that into an error.
                    interrupted = true;
                }
            }
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    void enterInterruptibly() throws InterruptedException {
        acquire(FOREVER);
    }

    boolean tryEnter(long nanos) throws InterruptedException {
        return acquire(Math.max(0, nanos));
    }

    boolean tryEnter() {
        PilotRuns.checkAborted();
        inherit();
        if (!phantomSide.tryLock()) {
            return false;
        }
        if (phantomHolds.getAsInt() > 1 || claim()) {
            return true;
        }
        phantomSide.unlock();
        return false;
    }

    void exit() {
        if (phantomHolds.getAsInt() == 1) {
            active.decrementAndGet();
            HELD.get().remove(this);
        }
        phantomSide.unlock();
    }

    /**
     * Implements unlock() in a run. A micro-forked thread may reach the end of a section that its
     * original has left in the meantime, in which case it holds nothing.
     */
    void release() {
        if (heldByCurrentThread()) {
            exit();
        } else if (!Checkpoint.isForked()) {
            throw new IllegalMonitorStateException();
        }
    }

    /**
     * Releases all gates of the calling thread. A task may end without its unlock(), for example because
     * the run was stopped, and the thread may be used again.
     */
    static void releaseAll() {
        for (PhantomGate g : new ArrayList<>(HELD.get().keySet())) {
            g.exitAll();
        }
        HELD.remove();
    }

    /** Fully releases the gate for a condition wait and returns the hold count to restore. */
    int exitAll() {
        int holds = holdCount();
        for (int i = 0; i < holds; i++) {
            exit();
        }
        return holds;
    }

    void enterAll(int holds) {
        for (int i = 0; i < holds; i++) {
            enter();
        }
    }

    /** Production side: called after the real lock was acquired. Never blocks. */
    void checkConflict(String what) {
        if (active.get() > 0) {
            lastConflict = "production thread " + Thread.currentThread().getName()
                    + " entered a critical section in which a phantom thread copies state: " + what;
            conflicts.incrementAndGet();
        }
    }

    /**
     * Phantom side: called before and after copying production state. Production enters a section before
     * it changes anything there, so a copy is consistent if there was no conflict until its end.
     */
    static void checkSnapshot() {
        Map<PhantomGate, Integer> held = HELD.get();
        if (held.isEmpty()) {
            return;
        }
        for (Map.Entry<PhantomGate, Integer> e : held.entrySet()) {
            PhantomGate g = e.getKey();
            if (g.conflicts.get() != e.getValue()) {
                PilotRuns.abort(PilotUtil.getPilotID(), g.lastConflict);
                PilotRuns.checkAborted();
            }
        }
    }

    private boolean acquire(long nanos) throws InterruptedException {
        long deadline = nanos == FOREVER ? FOREVER : System.nanoTime() + nanos;
        inherit();
        while (true) {
            PilotRuns.checkAborted();
            long slice = TimeUnit.MILLISECONDS.toNanos(20);
            if (deadline != FOREVER) {
                slice = Math.min(slice, deadline - System.nanoTime());
            }
            if (phantomSide.tryLock(Math.max(0, slice), TimeUnit.NANOSECONDS)) {
                if (phantomHolds.getAsInt() > 1 || claim()) {
                    return true;
                }
                // Not kept while production is inside, because a fork may have to take over the lock first.
                phantomSide.unlock();
                if (Thread.interrupted()) {
                    throw new InterruptedException();
                }
                LockSupport.parkNanos(this, POLL_NANOS);
            }
            if (expired(deadline)) {
                return false;
            }
        }
    }

    private boolean claim() {
        if (isHeldByProduction()) {
            return false;
        }
        int before = conflicts.get();
        active.incrementAndGet();
        if (isHeldByProduction()) {
            active.decrementAndGet();
            return false;
        }
        HELD.get().put(this, before);
        Fork f = Checkpoint.fork();
        if (f != null && !f.hasUsed(this)) {
            f.use(this, isEnteringAgain(f)); // set last, because other threads may enter from here on
        }
        return true;
    }

    private boolean isHeldByProduction() {
        List<Fork> heirs = Fork.heirs(MicroFork.of(PilotUtil.getPilotID()), this);
        Fork f = Checkpoint.fork();
        if (f != null && !f.hasUsed(this) && isEnteringAgain(f)) {
            heirs.add(f);
        }
        return real.isHeld(heirs);
    }

    /** Whether the calling fork is being fast-forwarded to the place where its original holds the lock. */
    private boolean isEnteringAgain(Fork f) {
        return real.isEnteredAgain() && f.isInPlace() && real.holds(f) > 0;
    }

    private static boolean expired(long deadline) {
        return deadline != FOREVER && System.nanoTime() - deadline >= 0;
    }
}
