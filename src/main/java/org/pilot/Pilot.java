package org.pilot;

import org.pilot.concurrency.PilotRegistry;
import org.pilot.concurrency.PilotRuns;
import org.pilot.concurrency.ThreadManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.function.Consumer;
import java.util.function.Predicate;

/**
 * The pilot API (paper, table 3).
 *
 * <pre>
 * RunId run = Pilot.start(() -> recovery.execute(args), Policy.defaults().timeBudget(60_000));
 * Pilot.observe(run, System.out::println);
 * if (Pilot.waitFinishOrAbort(run) == STATUS.SUCCESS) {
 *     recovery.execute(args);
 * } else {
 *     System.out.println(Pilot.report(run));
 * }
 * </pre>
 *
 * All methods but start work in every process that uses the same registry.
 */
public final class Pilot {
    private static final Logger LOG = LoggerFactory.getLogger(Pilot.class);
    private static final long POLL_MILLIS = 100;
    /** How long report() waits for the processes of a run that has just ended. */
    private static final long USAGE_WAIT_MILLIS = 3_000;

    private Pilot() {
    }

    /** Starts a pilot run at the given entry point. The caller goes on at once. */
    public static RunId start(EntryPoint entry, Policy policy) {
        return RunId.of(PilotUtil.getPilotID(PilotUtil.start(() -> {
            try {
                entry.run();
            } catch (RuntimeException | Error e) {
                throw e; // reported by the thread
            } catch (Exception e) {
                PilotUtil.error(e);
            }
        }, policy)));
    }

    /**
     * Passes all observations of a run to sink, on all machines and from its beginning. Does not block.
     * sink is called by a single thread, and for the last time with FINISHED.
     *
     * @return the current status
     */
    public static STATUS observe(RunId run, Consumer<Observation> sink) {
        STATUS now = result(run).status;
        Thread t = new Thread(() -> {
            try {
                deliver(run, sink);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (Exception e) {
                LOG.error("Cannot observe pilot run {} any more", run, e);
            }
        }, "pilot-observer-" + run);
        t.setDaemon(true);
        try (io.opentelemetry.context.Scope ignored = PilotUtil.suspend()) {
            t.start();
        }
        return now;
    }

    private static void deliver(RunId run, Consumer<Observation> sink) throws Exception {
        PilotRegistry registry = ThreadManager.registry();
        int events = 0;
        int errors = 0;
        long settled = 0;
        while (true) {
            RunResult r = result(run); // read before the observations, so that none is missing at the end
            List<Observation> batch = new ArrayList<>(registry.observations(run.asInt(), events));
            events += batch.size();
            List<String> e = registry.errors(run.asInt());
            for (; errors < e.size(); errors++) {
                String host = e.get(errors).startsWith("host ") ? e.get(errors).substring(5).split(",")[0] : "";
                batch.add(new Observation(Observation.Kind.ERROR, System.currentTimeMillis(), host, "", "",
                        e.get(errors)));
            }
            batch.forEach(sink);
            if (r.status != STATUS.RUNNING) {
                // The processes report their resource usage after the end.
                settled = settled == 0 ? System.nanoTime() : settled;
                if (isComplete(registry.observations(run.asInt(), 0)) && registry.observations(run.asInt(), events).isEmpty()
                        || System.nanoTime() - settled > USAGE_WAIT_MILLIS * 1_000_000) {
                    sink.accept(new Observation(Observation.Kind.FINISHED, r.endMillis, "", "", "", r.toString()));
                    return;
                }
            }
            Thread.sleep(POLL_MILLIS);
        }
    }

    /** Blocks until the run has ended on all machines, or its time is up. */
    public static STATUS waitFinishOrAbort(RunId run) {
        STATUS now = result(run).status;
        return now == STATUS.RUNNING ? PilotUtil.waitForEnd(run.asInt()) : now;
    }

    /**
     * Ends a run on all machines. Its threads are stopped and its state is released.
     *
     * @return the final status, which is not ABORTED if the run was over already
     */
    public static STATUS abort(RunId run) {
        return abort(run, "aborted by the caller");
    }

    static STATUS abort(RunId run, String reason) {
        STATUS now = result(run).status;
        if (now != STATUS.RUNNING) {
            return now;
        }
        try {
            return ThreadManager.registry().finish(run.asInt(), STATUS.ABORTED, reason);
        } catch (Exception e) {
            // Stops at least the threads in this process.
            PilotRuns.abort(run.asInt(), reason);
            throw new IllegalStateException("Cannot abort the pilot run on all machines", e);
        }
    }

    /** The summary of a run. During the run, it does not contain the resources. */
    public static Summary report(RunId run) {
        PilotRegistry registry = ThreadManager.registry();
        try {
            RunResult r = result(run);
            List<Observation> all = registry.observations(run.asInt(), 0);
            long deadline = System.currentTimeMillis() + USAGE_WAIT_MILLIS;
            while (r.status != STATUS.RUNNING && !isComplete(all)
                    // the run ended long ago, so there is nothing to wait for
                    && System.currentTimeMillis() < Math.min(deadline, r.endMillis + 10 * USAGE_WAIT_MILLIS)) {
                Thread.sleep(POLL_MILLIS);
                all = registry.observations(run.asInt(), 0);
            }
            return new Summary(run, r, registry.errors(run.asInt()), registry.firstError(run.asInt()), all);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("Cannot read the results of pilot run " + run, e);
        }
    }

    /** Whether every process that took part has reported its resource usage. */
    private static boolean isComplete(List<Observation> all) {
        Set<String> open = new HashSet<>();
        for (Observation o : all) {
            if (o.kind == Observation.Kind.JOINED) {
                open.add(o.process);
            }
        }
        if (open.isEmpty()) {
            return false; // the run was so short that no observation has arrived yet
        }
        for (Observation o : all) {
            if (o.kind == Observation.Kind.USAGE) {
                open.remove(o.process);
            }
        }
        return open.isEmpty();
    }

    static RunResult result(RunId run) {
        RunResult r;
        try {
            r = ThreadManager.registry().result(run.asInt());
        } catch (Exception e) {
            throw new IllegalStateException("Cannot read the state of pilot run " + run, e);
        }
        if (r == null) {
            throw new IllegalArgumentException("no pilot run " + run);
        }
        return r;
    }

    /** Called when a run starts. */
    static void stopWhen(RunId run, Predicate<Observation> condition) {
        observe(run, o -> {
            if (o.kind != Observation.Kind.FINISHED && condition.test(o) && result(run).status == STATUS.RUNNING) {
                abort(run, "stop condition: " + o.text.split("\n")[0]);
            }
        });
    }
}
