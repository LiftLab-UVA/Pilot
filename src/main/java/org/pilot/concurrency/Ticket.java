package org.pilot.concurrency;

import org.pilot.PilotUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.function.BooleanSupplier;

/**
 * Stands for one phantom thread, task or event that a run has to wait for. Work is registered by the
 * thread that hands it over, before the handover, and deregistered by the thread that executes it.
 * The threads and tasks of a process share one registration in the status registry, see
 * {@link Registrations}. An event has its own, which the sender has created.
 */
public final class Ticket implements AutoCloseable {
    private static final Logger LOG = LoggerFactory.getLogger(Ticket.class);
    private static final int ATTEMPTS = 4;

    final int pilotId;
    private boolean registered = true;
    private String event;   // the registration of an event, or null
    private boolean closed;

    private Ticket(int pilotId, String event) {
        this.pilotId = pilotId;
        this.event = event;
    }

    /**
     * Registers work of the current pilot run.
     *
     * @throws PilotAbortedError if the run is over or has too many threads
     */
    public static Ticket register() {
        int id = PilotUtil.getPilotID();
        Registrations.enter(id);
        return new Ticket(id, null);
    }

    /** For an event that another process has registered under a given name. */
    public static Ticket adopt(int pilotId, String event) {
        return new Ticket(pilotId, event);
    }

    /** Deregisters while the thread is idle, unless the condition holds. */
    synchronized void suspend(BooleanSupplier unless) {
        if (!unless.getAsBoolean()) {
            leave(true);
        }
    }

    private void leave(boolean idle) {
        if (registered) {
            registered = false;
            if (event == null) {
                Registrations.leave(pilotId, idle);
            } else {
                String e = event;
                event = null;
                deregister(e);
            }
        }
    }

    /**
     * Registers again. Called by the thread that sends the signal, which is registered itself, or after
     * a timeout.
     */
    synchronized void resume() {
        if (!registered && !closed) {
            Registrations.enter(pilotId);
            registered = true;
        }
    }

    @Override
    public synchronized void close() {
        leave(false);
        closed = true;
    }

    /** For work that another thread will take over within this time, with its own registration. */
    public void closeAfter(long millis) {
        Background.after(millis, this::close);
    }

    /** An interrupted thread cannot access ZooKeeper, but must still deregister. */
    private void deregister(String n) {
        if (PilotRuns.isAborted(pilotId)) {
            // All registrations are removed when the run is ended. They must stay until then, because a run
            // without registrations counts as successful.
            return;
        }
        boolean interrupted = Thread.interrupted();
        try {
            for (int i = 0; i < ATTEMPTS; i++) {
                try {
                    ThreadManager.registry().deregister(pilotId, n);
                    return;
                } catch (InterruptedException e) {
                    interrupted = true;
                }
            }
            LOG.warn("Interrupted while deregistering {} of pilot run {}", n, pilotId);
        } catch (Exception e) {
            LOG.warn("Cannot deregister {} of pilot run {}", n, pilotId, e);
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
