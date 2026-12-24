package org.pilot;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.ContextKey;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.trace.IdGenerator;
import org.pilot.concurrency.PilotAbortedError;
import org.pilot.concurrency.PilotRuns;
import org.pilot.concurrency.PilotRegistry;
import org.pilot.concurrency.SpawnChain;
import org.pilot.concurrency.ThreadManager;
import org.pilot.concurrency.Ticket;
import org.pilot.hooks.PilotThreads;
import org.pilot.trace.TraceRecorder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import static org.pilot.Constants.defaultSpanId;
import static org.pilot.Constants.pilotTraceId;

/** Entry points of the runtime: the pilot API of the paper and the hooks the engine injects. */
public final class PilotUtil {
    private static final Logger LOG = LoggerFactory.getLogger(PilotUtil.class);

    /** Context key that is part of every context. 0 or absent means production execution. */
    public static final String PILOT_ID_KEY = "pilot_id";
    /** HTTP headers. */
    public static final String PILOT_ID = "PilotID";
    public static final String SPAN_ID = "SpanID";

    private static final long POLL_MILLIS = 50;

    private PilotUtil() {
    }

    // ---- mode ----

    private static final ContextKey<Integer> MODE = ContextKey.named(PILOT_ID_KEY);

    /** False until this process sees its first pilot run, to keep the checks in production cheap. */
    private static volatile boolean used;

    public static boolean isDryRun() {
        return used && getPilotID() != 0;
    }

    public static int getPilotID() {
        return used ? getPilotID(Context.current()) : 0;
    }

    public static int getPilotID(Context ctx) {
        Integer id = ctx == null ? null : ctx.get(MODE);
        return id == null ? 0 : id;
    }

    public static Context getPilotContextInternal(Context ctx, int pilotId) {
        used = true;
        return ctx.with(MODE, pilotId);
    }

    /**
     * Leaves pilot mode for class initializers. A class is initialized once for production and all runs,
     * even if a phantom thread is the first to use it.
     */
    public static Scope suspend() {
        return isDryRun() ? Context.current().with(MODE, 0).makeCurrent() : Scope.noop();
    }

    public static void close(Scope s) {
        s.close();
    }

    // ---- runs; see Pilot for the API ----

    /** Creates a run without starting any thread. */
    public static Context newRun() {
        return newRun(Policy.defaults());
    }

    public static Context newRun(Policy policy) {
        TraceRecorder.initializeOpenTelemetry();
        int pilotId;
        try {
            pilotId = ThreadManager.registry().createRun(policy);
        } catch (Exception e) {
            throw new IllegalStateException("Cannot create a pilot run", e);
        }
        LOG.info("Starting pilot run {}", pilotId);
        STARTED.put(pilotId, System.nanoTime());
        if (policy.stopCondition() != null) {
            Pilot.stopWhen(RunId.of(pilotId), policy.stopCondition());
        }
        SpanContext root = SpanContext.createFromRemoteParent(pilotTraceId(pilotId),
                IdGenerator.random().generateSpanId(), TraceFlags.getSampled(), TraceState.getDefault());
        return getPilotContextInternal(Context.root(), pilotId).with(Span.wrap(root));
    }

    /**
     * Starts a pilot run of entryPoint on a phantom thread.
     *
     * @return the context of the run, for waitUntilPilotExecutionFinished
     */
    public static Context start(Runnable entryPoint) {
        return start(entryPoint, Policy.defaults());
    }

    static Context start(Runnable entryPoint, Policy policy) {
        Context ctx = newRun(policy);
        // The run has a registered thread before this method returns, so that a waiter does not see an empty
        // run.
        try (Scope ignored = ctx.makeCurrent()) {
            Thread t = entryPoint instanceof Thread
                    ? (Thread) entryPoint : new Thread(entryPoint, "pilot-" + getPilotID());
            t.setDaemon(true);
            startThread(State.own(t));
        }
        return ctx;
    }

    /** The time when this process started a run, which is the beginning of its time budget. */
    private static final Map<Integer, Long> STARTED = new ConcurrentHashMap<>();

    /** Blocks until every phantom thread of the run is done, on all nodes, or the time is up. */
    public static STATUS waitUntilPilotExecutionFinished(Context ctx) {
        return waitForEnd(getPilotID(ctx));
    }

    static STATUS waitForEnd(int pilotId) {
        if (pilotId == 0) {
            throw new IllegalArgumentException("not a context of a pilot run");
        }
        PilotRegistry registry = ThreadManager.registry();
        STATUS status = STATUS.ABORTED;
        String detail = "";
        boolean interrupted = false;
        try {
            detail = await(registry, pilotId);
            status = detail.startsWith(STILL_RUNNING) ? STATUS.TIMEOUT
                    : detail.isEmpty() ? STATUS.SUCCESS : STATUS.ABORTED;
            int errors = registry.errors(pilotId).size();
            if (errors > 0) {
                status = STATUS.FAIL;
                detail = errors + " error(s)";
            }
        } catch (InterruptedException e) {
            interrupted = true;
            detail = "the waiting thread was interrupted";
        } catch (Exception e) {
            // Without the registry the state of the run is unknown, so this must not be reported as a
            // success.
            LOG.error("Lost track of pilot run {}", pilotId, e);
            status = STATUS.ABORTED;
            detail = "lost track of it: " + e;
        }
        try {
            STATUS recorded = registry.finish(pilotId, status, detail);
            if (recorded != status) {
                status = recorded; // the run was ended by another thread or process
                detail = PilotRuns.abortReason(pilotId);
            }
        } catch (InterruptedException e) {
            interrupted = true;
            status = STATUS.ABORTED;
            PilotRuns.abort(pilotId, "the waiting thread was interrupted");
        } catch (Exception e) {
            LOG.error("Cannot record the result of pilot run {}", pilotId, e);
            status = STATUS.ABORTED;
            PilotRuns.abort(pilotId, "its result could not be recorded");
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
        STARTED.remove(pilotId);
        LOG.info("Pilot run {} finished: {} {}", pilotId, status, detail == null ? "" : detail);
        return status;
    }

    private static final String STILL_RUNNING = "still running: ";

    /** @return the reason why the run did not complete, or "" */
    private static String await(PilotRegistry registry, int pilotId) throws Exception {
        Policy policy = ThreadManager.policy(pilotId);
        long deadline = STARTED.getOrDefault(pilotId, System.nanoTime()) + policy.timeBudgetMillis() * 1_000_000;
        long firstError = 0;
        while (true) {
            if (firstError == 0 && !registry.errors(pilotId).isEmpty()) {
                firstError = System.nanoTime();
            }
            if (firstError != 0 && System.nanoTime() - firstError > policy.errorGraceMillis() * 1_000_000) {
                return ""; // the result is known, so the retries of the recovery code are not awaited
            }
            List<String> work = registry.threads(pilotId);
            if (work == null) {
                return "it was ended by somebody else";
            }
            // Events may have been sent to a process that was killed before the run; these are ignored. If a
            // process with threads of the run disappears, the result of the run is unknown.
            List<String> abandoned = registry.abandoned(work);
            for (String a : abandoned) {
                if (registry.isThread(a)) {
                    return "the process of " + a + " has disappeared";
                }
            }
            work.removeAll(abandoned);
            if (work.isEmpty()) {
                // Production may have just aborted the run, which is recorded in the background.
                String reason = PilotRuns.abortReason(pilotId);
                return reason == null ? "" : reason;
            }
            if (System.nanoTime() - deadline >= 0) {
                return STILL_RUNNING + work;
            }
            Thread.sleep(POLL_MILLIS);
        }
    }

    /** Ends the current or given run on all nodes. */
    public static void abort(Context ctx, String reason) {
        try {
            ThreadManager.registry().finish(getPilotID(ctx), STATUS.ABORTED, reason);
        } catch (Exception e) {
            throw new IllegalStateException("Cannot abort the pilot run", e);
        }
    }

    /** Records a failure of the recovery code under test. Does nothing in production execution. */
    public static void error(Throwable e) {
        int pilotId = getPilotID();
        if (pilotId == 0 || e instanceof PilotAbortedError) {
            return;
        }
        if (PilotRuns.isAborted(pilotId)) {
            // The phantom threads are being interrupted, so later errors are a consequence of that.
            LOG.info("Error after the end of pilot run {}: {}", pilotId, e.toString());
            return;
        }
        LOG.warn("Pilot run {} reports an error", pilotId, e);
        StringWriter text = new StringWriter();
        text.append("host ").append(getHostIdentifier())
                .append(", thread ").append(Thread.currentThread().getName()).append('\n');
        e.printStackTrace(new PrintWriter(text, true));
        boolean interrupted = Thread.interrupted();
        try {
            ThreadManager.registry().reportError(pilotId, text.toString());
        } catch (Exception ex) {
            // If the error were lost, a failed run would count as successful.
            LOG.error("Cannot record an error of pilot run {}; aborting it", pilotId, ex);
            abort(Context.current(), "an error could not be recorded: " + e);
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    // ---- hooks: handing work to other threads ----

    /** Replaces Thread.start() in instrumented code. */
    public static void startThread(Thread t) {
        PilotThreads.start(t);
    }

    // ---- hooks: crossing processes ----

    /**
     * Continues a pilot run that reached this process, on the calling thread.
     *
     * @param spawns the functions that led to the request, see {@link SpawnChain}, or null
     */
    public static Scope enterRemote(int pilotId, String spanId, String spawns, String what) {
        Scope run = enterRemote(pilotId, spanId, spawns, null, what);
        Scope step = TraceRecorder.child(Context.current(), what).makeCurrent();
        return () -> {
            step.close();
            run.close();
        };
    }

    /**
     * The same, without a separate step in the execution tree.
     *
     * @param registered the registration of the work, or null if it has none yet
     */
    public static Scope enterRemote(int pilotId, String spanId, String spawns, Ticket registered, String what) {
        TraceRecorder.initializeOpenTelemetry();
        String traceId = pilotTraceId(pilotId);
        String parent = spanId == null || spanId.length() != 16 ? defaultSpanId : spanId;
        SpanContext remote = SpanContext.createFromRemoteParent(traceId, parent,
                TraceFlags.getSampled(), TraceState.getDefault());
        Context ctx = getPilotContextInternal(Context.root(), pilotId).with(Span.wrap(remote));
        ctx = SpawnChain.extend(SpawnChain.received(ctx, spawns), what);
        Ticket ticket = registered;
        if (ticket == null) {
            try (Scope ignored = ctx.makeCurrent()) {
                ticket = Ticket.register();
            }
        }
        return ThreadManager.enter(ctx, ticket);
    }

    // ---- helpers ----

    private static final String HOST = hostName();

    public static String getHostIdentifier() {
        return HOST;
    }

    private static String hostName() {
        try {
            return java.net.InetAddress.getLocalHost().getHostName();
        } catch (java.net.UnknownHostException e) {
            return "unknown-host";
        }
    }
}
