package org.pilot.concurrency;

import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import org.pilot.PilotUtil;
import org.pilot.WeakIdentityMap;
import org.pilot.trace.Recording;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A task that a phantom thread hands to an executor. It carries the context of the run. Tasks of
 * production are not wrapped, except for tasks of a recorded recovery for which a run would wait.
 */
public final class PhantomTask<T> implements Runnable, Callable<T> {
    private static final Logger LOG = LoggerFactory.getLogger(PhantomTask.class);

    /** How exceptions of the task are reported, and when the run waits for the task. */
    public enum Kind {
        /** A Runnable: the application does not see an exception, so the run reports it. */
        RUNNABLE(true, true, true),
        /** A Callable: the application gets the exception from the future. */
        CALLABLE(false, true, true),
        /**
         * A scheduled task that is due soon. A task that schedules itself again does not count as a
         * feedback loop, and ends with the run.
         */
        DELAYED_RUNNABLE(true, true, false),
        DELAYED_CALLABLE(false, true, false),
        /** A periodic task, or one that is due much later. It is registered only while it executes. */
        DETACHED_RUNNABLE(true, false, false),
        DETACHED_CALLABLE(false, false, false);

        final boolean reportsErrors;
        final boolean registered;
        final boolean immediate;

        Kind(boolean reportsErrors, boolean registered, boolean immediate) {
            this.reportsErrors = reportsErrors;
            this.registered = registered;
            this.immediate = immediate;
        }
    }

    private static final Map<Integer, Set<Future<?>>> FUTURES = new ConcurrentHashMap<>();
    private static final WeakIdentityMap<Future<?>, PhantomTask<?>> TASKS = new WeakIdentityMap<>();

    static {
        ThreadManager.onCleanup(id -> {
            Set<Future<?>> futures = FUTURES.remove(id);
            if (futures != null) {
                futures.forEach(f -> f.cancel(false)); // its thread is stopped by PhantomThreads
            }
        });
    }

    private final Callable<T> body;
    private final Context ctx;
    private final boolean reportsErrors;
    /** Taken once, by the thread that runs the task or by discard(). */
    private final AtomicReference<Ticket> ticket;

    private PhantomTask(Callable<T> body, String function, Kind kind) {
        this.body = body;
        Context current = Context.current();
        ctx = kind.immediate ? SpawnChain.extend(current, function) : current;
        reportsErrors = kind.reportsErrors;
        ticket = new AtomicReference<>(kind.registered ? Ticket.register() : null);
    }

    public static Runnable wrap(Runnable r, Kind kind) {
        return wrap(r, r == null ? null : r.getClass().getName(), kind);
    }

    /** @param function what the task does, for the detection of feedback loops */
    public static Runnable wrap(Runnable r, String function, Kind kind) {
        if (!PilotUtil.isDryRun()) {
            return kind.registered ? Recording.wrap(r) : r;
        }
        if (r == null || r instanceof PhantomTask) {
            return r;
        }
        return new PhantomTask<>(() -> {
            r.run();
            return null;
        }, function, kind);
    }

    public static <T> Callable<T> wrap(Callable<T> c, Kind kind) {
        if (!PilotUtil.isDryRun()) {
            return kind.registered ? Recording.wrap(c) : c;
        }
        return c == null || c instanceof PhantomTask ? c : new PhantomTask<>(c, c.getClass().getName(), kind);
    }

    @Override
    public T call() throws Exception {
        Ticket t = ticket.getAndSet(null);
        if (t == null) {
            // Runs a detached task. Throws an exception once the run is over, which cancels a periodic task.
            try (Scope ignored = ctx.makeCurrent()) {
                t = Ticket.register();
            }
        }
        try (Scope ignored = ThreadManager.enter(ctx, t)) {
            return execute();
        }
    }

    private T execute() throws Exception {
        try {
            PilotRuns.checkAborted();
            return body.call();
        } catch (PilotAbortedError e) {
            LOG.info("Phantom task stopped: {}", e.getMessage());
            throw e;
        } catch (Throwable e) {
            if (reportsErrors) {
                PilotUtil.error(e);
            } else {
                LOG.info("Phantom task failed; its future delivers the exception", e);
            }
            throw e;
        }
    }

    @Override
    public void run() {
        try {
            call();
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException(e);
        }
    }

    // ---- futures ----

    /** For a task that was rejected or cancelled and will not run. */
    public static void discard(Object task) {
        Ticket t = task instanceof PhantomTask ? ((PhantomTask<?>) task).ticket.getAndSet(null) : null;
        if (t != null) {
            t.close();
        }
    }

    /** For the queue of an executor, which contains tasks or their futures. */
    public static void discardAll(java.util.Collection<Runnable> waiting) {
        for (Runnable r : waiting) {
            discard(r);
            if (r instanceof Future) {
                cancelled((Future<?>) r);
            }
        }
    }

    /** Remembers which task a future belongs to; the future is cancelled when the run ends. */
    public static <F extends Future<?>> F track(F f, Object task) {
        if (f != null && PilotUtil.isDryRun()) {
            FUTURES.computeIfAbsent(PilotUtil.getPilotID(), k -> ConcurrentHashMap.newKeySet()).add(f);
            if (task instanceof PhantomTask) {
                TASKS.put(f, (PhantomTask<?>) task);
            }
        }
        return f;
    }

    public static boolean isTracked(Future<?> f) {
        return FUTURES.getOrDefault(PilotUtil.getPilotID(), Collections.emptySet()).contains(f);
    }

    /** Call after a future was cancelled. */
    public static void cancelled(Future<?> f) {
        discard(TASKS.remove(f));
    }
}
