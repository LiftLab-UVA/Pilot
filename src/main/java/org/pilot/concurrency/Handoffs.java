package org.pilot.concurrency;

import io.opentelemetry.context.Context;
import org.pilot.PilotConfig;
import org.pilot.PilotUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Work that a pilot run handed to a production thread that was busy at that moment.
 *
 * In production, the thread would see the change in the next round of its loop. It is therefore
 * micro-forked at its next wait. Until then, the run has a registration for this work, so that it
 * does not end too early. If the thread does not return to the loop in time, the registration is
 * removed and the run continues.
 */
final class Handoffs {
    private static final Logger LOG = LoggerFactory.getLogger(Handoffs.class);

    private static final class Handoff {
        final Context ctx = Context.current();
        final Ticket ticket = Ticket.register();
    }

    /** Keys are a thread and the id of a run. */
    private static final Map<List<Object>, Handoff> PENDING = new ConcurrentHashMap<>();

    static {
        ThreadManager.onCleanup(id -> PENDING.keySet().removeIf(k -> k.get(1).equals(id)));
    }

    private Handoffs() {
    }

    private static List<Object> key(Thread t, int pilotId) {
        return Arrays.asList(t, pilotId);
    }

    /**
     * Phantom side: t is forked at its next wait, or immediately if it waits with a time limit.
     *
     * @param signal whether t missed a signal. Otherwise a variable has changed, which a thread that
     *               waits for a signal does not notice.
     */
    static void to(Thread t, boolean signal) {
        int pilotId = PilotUtil.getPilotID();
        List<Object> key = key(t, pilotId);
        if (PENDING.containsKey(key) || MicroFork.isForked(t, pilotId)) {
            return; // the forked thread uses the state of the run itself
        }
        if (!signal && waitKind(t) == Checkpoint.SIGNAL) {
            return;
        }
        Handoff h = new Handoff();
        if (PENDING.putIfAbsent(key, h) != null) {
            h.ticket.close();
            return;
        }
        // Checked after the entry was added: either the thread finds the entry, or the wait of the thread is
        // found here.
        int kind = waitKind(t);
        if (kind == Checkpoint.TIMED || kind == Checkpoint.SLEEP) {
            MicroFork.Position p = MicroFork.capture(t);
            if (p != null) {
                if (PENDING.remove(key, h)) {
                    finish(h, p, false);
                }
                return;
            }
            // The thread has just woken up, and may have read the variable before the change. The entry
            // stays.
        }
        if (kind == Checkpoint.SIGNAL && !signal) {
            withdraw(t);
            return;
        }
        Background.after(PilotConfig.handoffWaitMillis(), () -> {
            if (PENDING.remove(key, h)) {
                LOG.info("{} did not come back to its loop; pilot run {} goes on", t.getName(), pilotId);
                h.ticket.close();
            }
        });
    }

    private static int waitKind(Thread t) {
        List<Checkpoint.Frame> frames = ServiceThreads.of(t).frames();
        return frames.isEmpty() ? Checkpoint.CALL : frames.get(frames.size() - 1).waitKind();
    }

    /** Phantom side: removes the entry, because the caller has found the thread waiting and forks it. */
    static void withdraw(Thread t) {
        Handoff h = PENDING.remove(key(t, PilotUtil.getPilotID()));
        if (h != null) {
            h.ticket.close();
        }
    }

    /** Production side: called before the calling thread waits. Never blocks. */
    static void arrived() {
        if (PENDING.isEmpty()) {
            return;
        }
        Thread me = Thread.currentThread();
        PENDING.forEach((key, h) -> {
            if (key.get(0) == me && PENDING.remove(key, h)) {
                // The position is only valid at this moment. The rest is done in the background because it
                // accesses the registry.
                MicroFork.Position p = MicroFork.capture(me);
                Background.run(() -> finish(h, p, true));
            }
        });
    }

    private static void finish(Handoff h, MicroFork.Position p, boolean signalled) {
        try {
            MicroFork.fork(p, signalled, h.ctx);
        } finally {
            h.ticket.close(); // closed after the forked thread was registered
        }
    }
}
