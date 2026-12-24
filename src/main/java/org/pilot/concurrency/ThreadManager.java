package org.pilot.concurrency;

import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import org.pilot.PilotConfig;
import org.pilot.Policy;
import org.pilot.STATUS;
import org.pilot.State;
import org.pilot.trace.TraceRecorder;
import org.pilot.zookeeper.ZooKeeperRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.function.IntConsumer;

/**
 * Life cycle of pilot runs in this process: threads enter and leave runs, and the state of a run is
 * released at its end.
 */
public final class ThreadManager {
    private static final Logger LOG = LoggerFactory.getLogger(ThreadManager.class);
    private static final String PROCESS =
            ManagementFactory.getRuntimeMXBean().getName().replaceAll("[^A-Za-z0-9.-]", "-");
    private static final String MDC_KEY = "pilot";

    private static final List<IntConsumer> CLEANERS = new CopyOnWriteArrayList<>();
    private static final ThreadLocal<Ticket> CURRENT = new ThreadLocal<>();

    private static PilotRegistry registry;

    private ThreadManager() {
    }

    // ---- registry ----

    /** Unique among the processes that share a registry. */
    public static String processName() {
        return PROCESS;
    }

    public static synchronized PilotRegistry registry() {
        if (registry == null) {
            try {
                ZooKeeperRegistry r = new ZooKeeperRegistry(PilotConfig.zkConnect());
                // Ends the session, so that runs do not wait for this process.
                Runtime.getRuntime().addShutdownHook(new Thread(() -> {
                    try {
                        r.close();
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                }, "pilot-registry-close"));
                setRegistry(r);
            } catch (IOException e) {
                throw new IllegalStateException(e);
            }
        }
        return registry;
    }

    public static synchronized void setRegistry(PilotRegistry r) {
        registry = r;
        r.onFinished(ThreadManager::cleanup);
        PilotRuns.setAbortHandler((id, reason) -> {
            try {
                r.finish(id, STATUS.ABORTED, reason);
            } catch (Exception e) {
                LOG.error("Cannot abort pilot run {} in the registry", id, e);
            }
            cleanup(id);
        });
    }

    private static final Map<Integer, Policy> POLICIES = new ConcurrentHashMap<>();

    /** The limits of a run, which were stored in the registry when it started. */
    public static Policy policy(int pilotId) {
        Policy p = POLICIES.get(pilotId);
        if (p == null) {
            try {
                p = registry().policy(pilotId);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return Policy.defaults();
            } catch (Exception e) {
                LOG.warn("Cannot read the policy of pilot run {}; using the defaults", pilotId, e);
                return Policy.defaults();
            }
            if (!PilotRuns.isAborted(pilotId)) {
                POLICIES.put(pilotId, p);
            }
        }
        return p;
    }

    // ---- threads ----

    /** Binds the calling thread to ctx until the scope is closed, which also closes the ticket. */
    public static Scope enter(Context ctx, Ticket ticket) {
        Runnable leave = PhantomThreads.enter(ticket.pilotId);
        Ticket outer = CURRENT.get();
        // Executors of the target system may wrap a task again. A thread has a single registration, which it
        // can suspend while it is idle.
        boolean nested = outer != null && outer.pilotId == ticket.pilotId;
        if (nested) {
            ticket.close();
        } else {
            CURRENT.set(ticket);
        }
        Context before = Context.current();
        Scope scope = ctx.makeCurrent();
        String logged = MDC.get(MDC_KEY);
        tagLog(ticket.pilotId);
        return () -> {
            try {
                if (!nested) {
                    ticket.close();
                }
            } finally {
                if (logged == null) {
                    MDC.remove(MDC_KEY);
                } else {
                    MDC.put(MDC_KEY, logged);
                }
                CURRENT.set(outer);
                if (Cause.forget()) {
                    ctx.makeCurrent();
                }
                // Restores the previous context even if a scope opened in between was not closed. Otherwise
                // a pooled thread would run its next production task in pilot mode.
                scope.close();
                if (Context.current() != before) {
                    LOG.warn("A scope was leaked in pilot run {}", ticket.pilotId);
                    before.makeCurrent();
                }
                if (leave != null) {
                    PhantomGate.releaseAll();
                    leave.run();
                }
            }
        };
    }

    /** Makes the id of the run available to the log format of the target system. */
    static void tagLog(int pilotId) {
        MDC.put(MDC_KEY, "pilot:" + pilotId);
    }

    /** The registration of the calling thread, or null. */
    static Ticket currentTicket() {
        return CURRENT.get();
    }

    /** Implements Thread.sleep for phantom threads. The sleep ends with the run. */
    public static void sleep(long millis) throws InterruptedException {
        PilotRuns.checkAborted();
        if (Checkpoint.takeWakeup() != null) {
            return; // forked from a thread that was sleeping here, because it would see a change after this sleep
        }
        // A forked thread that sleeps in its service loop is idle. Other sleeping threads still have work to
        // do, except for long sleeps: these belong to periodic work in a loop that may never end, for
        // example in a thread that the run was the first to start.
        Ticket ticket = CURRENT.get();
        if (ticket != null && (Checkpoint.isForked() && Checkpoint.idleAfterMillis() == 0
                || millis > PilotConfig.idleSleepMillis())) {
            SharedState.sleep(ticket, millis);
        } else {
            Thread.sleep(millis);
        }
        PilotRuns.checkAborted();
    }

    // ---- end of a run ----

    /** Adds an action that releases what a run holds in this process. */
    public static void onCleanup(IntConsumer cleaner) {
        CLEANERS.add(cleaner);
    }

    /** Stops the remaining threads of a finished run in this process. */
    static void cleanup(int pilotId) {
        PilotRuns.over(pilotId);
        PhantomThreads.reclaim(pilotId);
        POLICIES.remove(pilotId);
        for (IntConsumer l : CLEANERS) {
            try {
                l.accept(pilotId);
            } catch (RuntimeException e) {
                LOG.error("Cannot release everything of pilot run {}", pilotId, e);
            }
        }
        State.discard(pilotId);
        TraceRecorder.flushQueue();
        RunRecorder.finish(pilotId);
    }
}
