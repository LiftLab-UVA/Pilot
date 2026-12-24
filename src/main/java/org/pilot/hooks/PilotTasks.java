package org.pilot.hooks;

import org.pilot.PilotUtil;
import org.pilot.WeakIdentityMap;

import java.util.Collection;
import java.util.Date;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinTask;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.Timer;
import java.util.TimerTask;
import java.util.stream.BaseStream;
import java.util.stream.Stream;

/**
 * Tasks that are executed by threads of the Java library. In a run, fork/join tasks and parallel
 * streams use only the calling thread, and timers use a scheduler of the run.
 */
public final class PilotTasks {
    private PilotTasks() {
    }

    // ---- fork/join ----

    public static <T> T invoke(ForkJoinPool p, ForkJoinTask<T> t) {
        return PilotUtil.isDryRun() ? t.invoke() : p.invoke(t);
    }

    public static void execute(ForkJoinPool p, ForkJoinTask<?> t) {
        if (PilotUtil.isDryRun()) {
            t.quietlyInvoke();
        } else {
            p.execute(t);
        }
    }

    public static <T> ForkJoinTask<T> submit(ForkJoinPool p, ForkJoinTask<T> t) {
        return PilotUtil.isDryRun() ? fork(t) : p.submit(t);
    }

    public static <T> ForkJoinTask<T> fork(ForkJoinTask<T> t) {
        if (!PilotUtil.isDryRun()) {
            return t.fork();
        }
        t.quietlyInvoke(); // join() returns the result or throws the exception
        return t;
    }

    public static void invokeAll(ForkJoinTask<?> a, ForkJoinTask<?> b) {
        if (PilotUtil.isDryRun()) {
            a.invoke();
            b.invoke();
        } else {
            ForkJoinTask.invokeAll(a, b);
        }
    }

    public static void invokeAll(ForkJoinTask<?>[] tasks) {
        if (PilotUtil.isDryRun()) {
            for (ForkJoinTask<?> t : tasks) {
                t.invoke();
            }
        } else {
            ForkJoinTask.invokeAll(tasks);
        }
    }

    public static <T extends ForkJoinTask<?>> Collection<T> invokeAll(Collection<T> tasks) {
        if (!PilotUtil.isDryRun()) {
            return ForkJoinTask.invokeAll(tasks);
        }
        tasks.forEach(ForkJoinTask::invoke);
        return tasks;
    }

    public static <E> Stream<E> parallelStream(Collection<E> c) {
        return PilotUtil.isDryRun() ? c.stream() : c.parallelStream();
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    public static BaseStream parallel(BaseStream s) {
        return PilotUtil.isDryRun() ? s.sequential() : s.parallel();
    }

    // ---- timers ----

    private static final Map<Integer, ScheduledExecutorService> TIMERS = new ConcurrentHashMap<>();
    private static final WeakIdentityMap<TimerTask, Future<?>> SCHEDULED = new WeakIdentityMap<>();

    static {
        org.pilot.concurrency.ThreadManager.onCleanup(id -> {
            ExecutorService e = TIMERS.remove(id);
            if (e != null) {
                e.shutdownNow();
            }
        });
    }

    private static ScheduledExecutorService timer() {
        return TIMERS.computeIfAbsent(PilotUtil.getPilotID(), id -> {
            ScheduledExecutorService e = Executors.newScheduledThreadPool(1, r -> {
                Thread t = new Thread(r, "pilot-" + id + "-timer");
                t.setDaemon(true);
                return t;
            });
            return org.pilot.State.own(e);
        });
    }

    private static long until(Date d) {
        return Math.max(0, d.getTime() - System.currentTimeMillis());
    }

    public static void schedule(Timer t, TimerTask task, long delay) {
        if (PilotUtil.isDryRun()) {
            SCHEDULED.put(task, PilotExecutors.schedule(timer(), (Runnable) task, delay, TimeUnit.MILLISECONDS));
        } else {
            t.schedule(task, delay);
        }
    }

    public static void schedule(Timer t, TimerTask task, Date at) {
        if (PilotUtil.isDryRun()) {
            schedule(t, task, until(at));
        } else {
            t.schedule(task, at);
        }
    }

    public static void schedule(Timer t, TimerTask task, long delay, long period) {
        if (PilotUtil.isDryRun()) {
            SCHEDULED.put(task, PilotExecutors.scheduleWithFixedDelay(timer(), task, delay, period,
                    TimeUnit.MILLISECONDS));
        } else {
            t.schedule(task, delay, period);
        }
    }

    public static void schedule(Timer t, TimerTask task, Date first, long period) {
        if (PilotUtil.isDryRun()) {
            schedule(t, task, until(first), period);
        } else {
            t.schedule(task, first, period);
        }
    }

    public static void scheduleAtFixedRate(Timer t, TimerTask task, long delay, long period) {
        if (PilotUtil.isDryRun()) {
            schedule(t, task, delay, period);
        } else {
            t.scheduleAtFixedRate(task, delay, period);
        }
    }

    public static void scheduleAtFixedRate(Timer t, TimerTask task, Date first, long period) {
        if (PilotUtil.isDryRun()) {
            schedule(t, task, until(first), period);
        } else {
            t.scheduleAtFixedRate(task, first, period);
        }
    }

    /** A run does not cancel a timer of production. The tasks of the run end with the run. */
    public static void cancel(Timer t) {
        if (!PilotUtil.isDryRun()) {
            t.cancel();
        }
    }

    public static boolean cancel(TimerTask t) {
        if (!PilotUtil.isDryRun()) {
            return t.cancel();
        }
        Future<?> f = SCHEDULED.remove(t);
        return f != null && PilotExecutors.cancel(f, false);
    }
}
