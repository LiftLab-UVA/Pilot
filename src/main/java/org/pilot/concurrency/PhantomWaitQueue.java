package org.pilot.concurrency;

import io.opentelemetry.context.Context;
import org.pilot.PilotUtil;
import org.pilot.trace.Recording;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/**
 * Waiters of one condition, monitor, latch or queue (paper appendix B.3, "synchronization
 * primitives").
 *
 * Production waiters block on the real primitive and are only recorded here. When a phantom
 * thread signals, a recorded production waiter stays blocked and is micro-forked instead.
 */
final class PhantomWaitQueue {
    private static final long POLL_NANOS = TimeUnit.MILLISECONDS.toNanos(5);

    static final class Node {
        final Thread thread = Thread.currentThread();
        final int pilotId; // 0 for a production waiter
        private volatile boolean signalled;
        private volatile Ticket idle;
        /** Whether this is a service thread of production. */
        private boolean serves;
        /** The context of the thread that has sent the signal. */
        private volatile Context cause;

        Node(int pilotId) {
            this.pilotId = pilotId;
        }
    }

    private final ConcurrentLinkedQueue<Node> waiters = new ConcurrentLinkedQueue<>();
    private final AtomicLong originalSignals = new AtomicLong();
    /** Service threads of production that have waited here and may return. */
    private final Set<Thread> regulars = Collections.newSetFromMap(new WeakHashMap<>());

    /** Production side: bracket the real wait with enterOriginal() and leave(). */
    Node enterOriginal() {
        Node n = new Node(0);
        if (ServiceThreads.isServing()) {
            n.serves = true;
            synchronized (regulars) {
                regulars.add(n.thread);
            }
            if (Recording.isRecorded()) {
                Cause.none();
            }
        }
        waiters.add(n);
        Handoffs.arrived(); // needed if a phantom thread has signalled before the node was added
        return n;
    }

    void leave(Node n) {
        waiters.remove(n);
        if (n.serves && n.cause != null) {
            Cause.is(n.cause);
        }
    }

    /**
     * Production side, called before a waiter can continue: if the calling thread works for a recorded
     * recovery, the service threads that it wakes are recorded as well.
     */
    void originalWakes(boolean all) {
        if (!Recording.isRecorded()) {
            return;
        }
        for (Node n : waiters) {
            if (n.pilotId == 0) {
                n.cause = Context.current();
                if (!all) {
                    return;
                }
            }
        }
    }

    /** Production side: lets waiting phantoms re-check their predicate, which Condition allows. */
    void originalSignalled() {
        originalSignals.incrementAndGet();
    }

    Node enterPhantom() {
        Node n = new Node(PilotUtil.getPilotID());
        waiters.add(n);
        return n;
    }

    long signalEpoch() {
        return originalSignals.get();
    }

    /**
     * Parks the calling phantom thread. The caller has already released its gate.
     *
     * @return false after a timeout
     */
    boolean park(Node n, long epoch, long nanos, boolean interruptible) throws InterruptedException {
        long deadline = nanos == PhantomGate.FOREVER ? nanos : System.nanoTime() + nanos;
        boolean interrupted = false;
        Ticket ticket = ThreadManager.currentTicket();
        long idleAfter = ticket == null ? -1 : Checkpoint.idleAfterMillis();
        long idleAt = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(idleAfter);
        SharedState.Poller poller = null;
        if (idleAfter == 0) {
            Cause.none();
        }
        try {
            while (!n.signalled && originalSignals.get() == epoch) {
                PilotRuns.checkAborted();
                if (idleAfter >= 0 && n.idle == null && System.nanoTime() - idleAt >= 0) {
                    n.idle = ticket;
                    if (deadline != PhantomGate.FOREVER) {
                        poller = SharedState.poll(ticket);
                    }
                    SharedState.Poller p = poller;
                    ticket.suspend(() -> n.signalled || p != null && p.isWoken());
                }
                if (Thread.interrupted()) {
                    if (interruptible) {
                        throw new InterruptedException();
                    }
                    interrupted = true;
                }
                long slice = POLL_NANOS;
                if (deadline != PhantomGate.FOREVER) {
                    long left = deadline - System.nanoTime();
                    if (left <= 0 || poller != null && poller.isWoken()) {
                        return false;
                    }
                    slice = Math.min(slice, left);
                }
                LockSupport.parkNanos(this, slice);
            }
            return true;
        } finally {
            waiters.remove(n);
            if (poller != null) {
                SharedState.remove(poller);
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            if (n.idle != null) {
                ticket.resume();
            }
            Context cause = n.cause != null || poller == null ? n.cause : poller.cause();
            if (idleAfter == 0 && cause != null) {
                Cause.is(cause);
            }
        }
    }

    /**
     * Phantom side: wakes one waiter of this pilot run, or forks one production waiter.
     *
     * @return whether there was a waiter
     */
    boolean signal() {
        int pilotId = PilotUtil.getPilotID();
        for (Node n : waiters) {
            if (wake(n, pilotId)) {
                return true;
            }
        }
        handOff();
        return false;
    }

    void signalAll() {
        int pilotId = PilotUtil.getPilotID();
        for (Node n : waiters) {
            wake(n, pilotId);
        }
        handOff();
    }

    /** Service threads that are busy process the signalled work before they wait here again. */
    private void handOff() {
        List<Thread> threads;
        synchronized (regulars) {
            if (regulars.isEmpty()) {
                return;
            }
            threads = new ArrayList<>(regulars);
        }
        for (Node n : waiters) {
            threads.remove(n.thread);
        }
        for (Thread t : threads) {
            if (t.isAlive()) {
                Handoffs.to(t, true);
            }
        }
        // A thread may have started to wait before it could see the handoff.
        for (Node n : waiters) {
            if (threads.contains(n.thread) && wake(n, PilotUtil.getPilotID())) {
                Handoffs.withdraw(n.thread);
            }
        }
    }

    private boolean wake(Node n, int pilotId) {
        if (n.pilotId == 0) {
            return !MicroFork.isForked(n.thread, pilotId)
                    && MicroFork.fork(MicroFork.capture(n.thread), true, Context.current()) != null;
        }
        if (n.pilotId != pilotId || n.signalled) {
            return false;
        }
        n.cause = Context.current();
        n.signalled = true; // set first, so that the waiter does not suspend its ticket any more
        Ticket ticket = n.idle;
        if (ticket != null) {
            ticket.resume(); // registered before the calling thread can deregister itself
        }
        LockSupport.unpark(n.thread);
        return true;
    }
}
