package org.pilot.concurrency;

import org.pilot.Observation;
import org.pilot.Observation.Kind;
import org.pilot.PilotUtil;
import org.pilot.Summary;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Records what the threads of this process do and use in pilot runs. The observations are sent to
 * the registry in batches, so that every process can observe a run and create its summary.
 */
public final class RunRecorder {
    private static final Logger LOG = LoggerFactory.getLogger(RunRecorder.class);
    private static final long BATCH_MILLIS = 200;
    /** Number of steps that are reported individually. Further steps are only counted. */
    private static final int MAX_STEPS = 2_000;
    /** How long to wait at the end of a run for threads that are being stopped. */
    private static final long LAST_THREADS_MILLIS = 1_000;

    private static final Path IO = Paths.get("/proc/thread-self/io");
    private static final com.sun.management.ThreadMXBean THREADS = threads();

    private static final Map<Integer, RunRecorder> RUNS = new ConcurrentHashMap<>();

    private final int pilotId;
    private final Object flushing = new Object();
    private final Map<String, Integer> steps = new TreeMap<>();
    private int stepCount;
    private List<Observation> pending = new ArrayList<>();
    private int threads;
    private int running;
    private int peak;
    private long cpuNanos;
    private long allocated;
    private long read;
    private long written;
    private int zooKeeperChanges;

    private RunRecorder(int pilotId) {
        this.pilotId = pilotId;
    }

    private static com.sun.management.ThreadMXBean threads() {
        java.lang.management.ThreadMXBean b = ManagementFactory.getThreadMXBean();
        return b instanceof com.sun.management.ThreadMXBean ? (com.sun.management.ThreadMXBean) b : null;
    }

    // ---- observations ----

    /** Records something that a run does in the calling thread. Does nothing once the run is over. */
    public static void add(int pilotId, Kind kind, String text) {
        RunRecorder r = RUNS.get(pilotId);
        if (r != null) {
            r.observe(kind, Thread.currentThread().getName(), text);
        }
    }

    private synchronized void observe(Kind kind, String thread, String text) {
        if (kind == Kind.STEP) {
            steps.merge(text, 1, Integer::sum);
            if (++stepCount > MAX_STEPS) {
                return;
            }
        }
        if (pending.isEmpty()) {
            Background.after(BATCH_MILLIS, this::flush);
        }
        pending.add(new Observation(kind, System.currentTimeMillis(), PilotUtil.getHostIdentifier(),
                ThreadManager.processName(), thread, text));
    }

    /**
     * Batches are sent one after the other, so that a process that finds the last one in the registry
     * also finds all others.
     */
    private void flush() {
        synchronized (flushing) {
            List<Observation> batch;
            synchronized (this) {
                batch = pending;
                pending = new ArrayList<>();
            }
            if (batch.isEmpty()) {
                return;
            }
            try {
                ThreadManager.registry().observe(pilotId, batch);
            } catch (Exception e) {
                LOG.warn("Lost {} observations of pilot run {}", batch.size(), pilotId, e);
            }
        }
    }

    // ---- resources ----

    /** CPU time, allocated bytes, and bytes read and written of the calling thread. */
    private static long[] used() {
        long[] u = new long[4];
        if (THREADS != null) {
            u[0] = THREADS.isCurrentThreadCpuTimeSupported() ? THREADS.getCurrentThreadCpuTime() : 0;
            u[1] = THREADS.isThreadAllocatedMemorySupported()
                    ? THREADS.getThreadAllocatedBytes(Thread.currentThread().getId()) : 0;
        }
        try {
            for (String line : new String(Files.readAllBytes(IO), StandardCharsets.US_ASCII).split("\n")) {
                if (line.startsWith("rchar: ")) {
                    u[2] = Long.parseLong(line.substring(7).trim());
                } else if (line.startsWith("wchar: ")) {
                    u[3] = Long.parseLong(line.substring(7).trim());
                }
            }
        } catch (IOException | RuntimeException e) {
            LOG.debug("No I/O statistics on this system", e);
        }
        return u;
    }

    /** The ZooKeeper client writes with a production thread, so its traffic is not counted. */
    public static void changedZooKeeper(int pilotId, int nodes) {
        RunRecorder r = RUNS.get(pilotId);
        if (r != null) {
            synchronized (r) {
                r.zooKeeperChanges += nodes;
            }
        }
    }

    /** The calling thread enters a run. @return the action for leaving it */
    static Runnable enter(int pilotId) {
        RunRecorder r = RUNS.computeIfAbsent(pilotId, k -> {
            RunRecorder n = new RunRecorder(pilotId);
            n.observe(Kind.JOINED, "", ThreadManager.processName());
            return n;
        });
        synchronized (r) {
            r.threads++;
            r.peak = Math.max(r.peak, ++r.running);
        }
        long[] before = used();
        return () -> {
            long[] now = used();
            synchronized (r) {
                r.running--;
                r.cpuNanos += now[0] - before[0];
                r.allocated += now[1] - before[1];
                r.read += now[2] - before[2];
                r.written += now[3] - before[3];
            }
        };
    }

    /** Called when the run is over. Threads that are being stopped are still counted if they end soon. */
    static void finish(int pilotId) {
        RunRecorder r = RUNS.get(pilotId);
        if (r != null) {
            r.finishWithin(System.nanoTime() + LAST_THREADS_MILLIS * 1_000_000);
        }
    }

    private void finishWithin(long deadline) {
        synchronized (this) {
            if (running > 0 && System.nanoTime() - deadline < 0) {
                Background.after(20, () -> finishWithin(deadline));
                return;
            }
        }
        if (!RUNS.remove(pilotId, this)) {
            return;
        }
        synchronized (this) {
            steps.forEach((step, n) -> observe(Kind.COVERAGE, "", n + " " + step));
            observe(Kind.USAGE, "", Summary.Usage.encode(threads, peak, cpuNanos / 1_000_000, allocated, read, written,
                    zooKeeperChanges));
        }
        flush();
    }
}
