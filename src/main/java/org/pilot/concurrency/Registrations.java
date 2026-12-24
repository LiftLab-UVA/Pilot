package org.pilot.concurrency;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The registration of this process in the status registry. A process with threads or tasks of a run
 * has one registration for all of them, and counts them locally. After a task or request has ended,
 * the registration is kept for KEEP_MILLIS, because the next one often follows at once.
 */
final class Registrations {
    private static final Logger LOG = LoggerFactory.getLogger(Registrations.class);
    private static final long KEEP_MILLIS = 20;
    private static final AtomicLong NAMES = new AtomicLong();

    private static final class Entry {
        int users;
        /** Null while the process is not registered. */
        String name;
        /** When the last task or request has ended. */
        long lastEnd;
        /** Whether a call of release() is scheduled. */
        boolean scheduled;
    }

    private static final Map<Integer, Entry> RUNS = new ConcurrentHashMap<>();

    static {
        ThreadManager.onCleanup(RUNS::remove);
    }

    private Registrations() {
    }

    /** @throws PilotAbortedError if the run is over or has too many threads */
    static void enter(int id) {
        PilotRuns.checkAborted(id);
        int max = ThreadManager.policy(id).maxThreads();
        Entry e = RUNS.computeIfAbsent(id, k -> new Entry());
        synchronized (e) {
            if (e.users < max) {
                if (e.name == null) {
                    e.name = register(id, e);
                }
                e.users++;
                return;
            }
        }
        throw PilotRuns.abortNow(id, "more than " + max + " phantom threads");
    }

    private static String register(int id, Entry e) {
        String name = ThreadManager.processName() + "-" + NAMES.incrementAndGet();
        boolean registered = false;
        try {
            ThreadManager.registry().register(id, name);
            registered = true;
            return name;
        } catch (InterruptedException x) {
            Thread.currentThread().interrupt();
            throw new PilotAbortedError("interrupted while joining pilot run " + id);
        } catch (Exception x) {
            throw new PilotAbortedError("cannot join pilot run " + id + ", it may be over: " + x);
        } finally {
            if (!registered && e.users == 0) {
                RUNS.remove(id, e);
            }
        }
    }

    /** @param idle whether the thread stays in the run without work; the registration is then not kept */
    static void leave(int id, boolean idle) {
        Entry e = RUNS.get(id);
        if (e == null) {
            return; // the run is over
        }
        synchronized (e) {
            if (--e.users > 0) {
                return;
            }
            if (idle) {
                Background.run(() -> release(id, e, 0));
                return;
            }
            e.lastEnd = System.nanoTime();
            if (!e.scheduled) {
                releaseAfter(KEEP_MILLIS, id, e);
            }
        }
    }

    private static void releaseAfter(long millis, int id, Entry e) {
        e.scheduled = true;
        Background.after(millis, () -> {
            synchronized (e) {
                e.scheduled = false;
                release(id, e, KEEP_MILLIS);
            }
        });
    }

    private static void release(int id, Entry e, long keepMillis) {
        synchronized (e) {
            // The registrations of an aborted run stay until it is ended, because a run without registrations
            // counts as successful.
            if (e.users > 0 || e.name == null || PilotRuns.isAborted(id)) {
                return;
            }
            long left = keepMillis - TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - e.lastEnd);
            if (keepMillis > 0 && left > 0) {
                releaseAfter(left, id, e);
                return;
            }
            String name = e.name;
            e.name = null;
            try {
                ThreadManager.registry().deregister(id, name);
            } catch (InterruptedException x) {
                Thread.currentThread().interrupt();
            } catch (Exception x) {
                LOG.warn("Cannot leave pilot run {}", id, x);
            }
        }
    }
}
