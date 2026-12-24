package org.pilot.concurrency;

import org.pilot.PilotUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;

/**
 * The threads that execute pilot runs in this process, and their reclamation.
 *
 * When a run ends, its threads are interrupted repeatedly until they have ended, because recovery
 * code may ignore an interrupt, or not reach a point where the runtime can stop it. A borrowed
 * thread, such as one that serves an HTTP request, is not interrupted after it has left the run,
 * because it may be executing production work again.
 */
public final class PhantomThreads {
    private static final Logger LOG = LoggerFactory.getLogger(PhantomThreads.class);
    private static final long FIRST_RETRY_MILLIS = 50;
    private static final long LAST_RETRY_MILLIS = 5_000;
    private static final long REPORT_AFTER_MILLIS = 10_000;
    private static final long ORPHAN_MARGIN_MILLIS = 15_000;

    private static final class Member {
        final Thread thread = Thread.currentThread();
        private boolean interrupted;
        private boolean left;

        synchronized void interrupt() {
            if (!left) {
                interrupted = true;
                thread.interrupt();
            }
        }

        synchronized void leave() {
            left = true;
            if (interrupted) {
                Thread.interrupted(); // the interrupt was meant for the work of the run
            }
        }
    }

    private static final Map<Integer, Map<Thread, Member>> RUNS = new ConcurrentHashMap<>();

    private PhantomThreads() {
    }

    /** Actions of production that are deferred until no thread of a run is left in this process. */
    private static final Queue<Runnable> DEFERRED = new ConcurrentLinkedQueue<>();

    /**
     * Defers an action that releases a resource, such as mapped memory, which a run may be using.
     *
     * @return false if there is no run, in which case the caller has to execute the action
     */
    public static boolean defer(Runnable action) {
        if (!isActive()) {
            return false;
        }
        DEFERRED.add(action);
        if (!isActive()) {
            Background.run(PhantomThreads::runDeferred);
        }
        return true;
    }

    private static boolean isActive() {
        for (Map<Thread, Member> m : RUNS.values()) {
            if (!m.isEmpty()) {
                return true;
            }
        }
        return false;
    }

    private static void runDeferred() {
        for (Runnable r; !isActive() && (r = DEFERRED.poll()) != null; ) {
            r.run();
        }
    }

    /** @return the action for leaving, or null if the calling thread belongs to the run already */
    static Runnable enter(int pilotId) {
        if (!RUNS.containsKey(pilotId)) {
            // Shadow state belongs to one run at a time. This process may be notified of the end of the
            // previous run after the start of the new one.
            for (Integer id : RUNS.keySet()) {
                if (id < pilotId && !PilotRuns.isAborted(id)) {
                    ThreadManager.cleanup(id);
                }
            }
            follow(pilotId);
        }
        Map<Thread, Member> members = RUNS.computeIfAbsent(pilotId, k -> new ConcurrentHashMap<>());
        Member me = new Member();
        if (members.putIfAbsent(me.thread, me) != null) {
            return null;
        }
        Runnable recorded = RunRecorder.enter(pilotId);
        if (PilotRuns.isAborted(pilotId)) {
            reclaim(pilotId); // the run has ended in the meantime, and may have been reclaimed before
        }
        return () -> {
            me.leave();
            recorded.run();
            members.remove(me.thread);
            if (!DEFERRED.isEmpty() && !isActive()) {
                Background.run(PhantomThreads::runDeferred);
            }
        };
    }

    /** Called for the first thread of a run in this process: schedules the end of the run here. */
    private static void follow(int pilotId) {
        try {
            ThreadManager.registry().follow(pilotId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            LOG.warn("This process may not hear of the end of pilot run {}", pilotId, e);
        }
        // Normally the process that waits for the run ends it in time. This covers the case that it has
        // crashed.
        Background.after(ThreadManager.policy(pilotId).timeBudgetMillis() + ORPHAN_MARGIN_MILLIS,
                () -> PilotRuns.abort(pilotId, "nobody ended it in time"));
    }

    /** Whether t works for the pilot run of the calling thread. */
    public static boolean contains(Thread t) {
        return RUNS.getOrDefault(PilotUtil.getPilotID(), Collections.emptyMap()).containsKey(t);
    }

    /** The thread that replaces t in the current run if t was micro-forked, else t. */
    public static Thread continuationOf(Thread t) {
        return MicroFork.phantomOf(t, PilotUtil.getPilotID());
    }

    /** Interrupts a thread of the calling thread's run; has no effect on other threads. */
    public static void interrupt(Thread t) {
        Member m = RUNS.getOrDefault(PilotUtil.getPilotID(), Collections.emptyMap()).get(t);
        if (m != null) {
            m.interrupt();
        }
    }

    /** Names of the threads that still work for a run. */
    public static Collection<String> of(int pilotId) {
        Collection<String> names = new ArrayList<>();
        RUNS.getOrDefault(pilotId, Collections.emptyMap()).keySet().forEach(t -> names.add(t.getName()));
        return names;
    }

    /** Stops the threads of a run that is over. Does not wait. */
    static void reclaim(int pilotId) {
        reclaim(pilotId, System.nanoTime(), FIRST_RETRY_MILLIS, false);
    }

    private static void reclaim(int pilotId, long since, long retry, boolean reported) {
        Map<Thread, Member> members = RUNS.get(pilotId);
        if (members == null) {
            return;
        }
        long age = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - since);
        boolean first = retry == FIRST_RETRY_MILLIS;
        boolean report = !reported && age > REPORT_AFTER_MILLIS;
        for (Member m : members.values()) {
            if (first) {
                LOG.info("Stopping phantom thread {} of finished pilot run {} at {}",
                        m.thread.getName(), pilotId, position(m.thread));
            } else if (report) {
                Exception stack = new Exception("stack of " + m.thread.getName());
                stack.setStackTrace(m.thread.getStackTrace());
                LOG.warn("Phantom thread {} of pilot run {} does not stop", m.thread.getName(), pilotId, stack);
            }
            m.interrupt();
        }
        if (members.isEmpty()) {
            RUNS.remove(pilotId, members);
            return;
        }
        Background.after(retry, () -> reclaim(pilotId, since, Math.min(2 * retry, LAST_RETRY_MILLIS),
                reported || report));
    }

    /** The innermost frame outside of the Java library and the runtime. */
    private static String position(Thread t) {
        for (StackTraceElement e : t.getStackTrace()) {
            if (!e.getClassName().startsWith("java.") && !e.getClassName().startsWith("sun.")
                    && !e.getClassName().startsWith("org.pilot.")) {
                return e.toString();
            }
        }
        return "its end";
    }
}
