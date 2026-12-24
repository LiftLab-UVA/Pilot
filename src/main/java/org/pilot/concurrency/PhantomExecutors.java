package org.pilot.concurrency;

import org.pilot.PilotUtil;
import org.pilot.State;
import org.pilot.WeakIdentityMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.util.Map;
import java.util.Queue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionHandler;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.SynchronousQueue;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Thread pools of pilot runs.
 *
 * Tasks of a run must not wait in the queues of the pools of production or occupy their threads,
 * because a phantom task that waits for a lock would delay production tasks. Each run therefore has
 * its own pool for every pool of production that it uses, with the same limits. Pools that a run
 * creates itself are used directly. All of them are shut down when the run ends.
 */
public final class PhantomExecutors {
    private static final Logger LOG = LoggerFactory.getLogger(PhantomExecutors.class);
    private static final long KEEP_ALIVE_SECONDS = 2;

    private static final class Pools {
        final WeakIdentityMap<Executor, ExecutorService> shadows = new WeakIdentityMap<>();
        final Queue<ExecutorService> all = new ConcurrentLinkedQueue<>();
    }

    private static final Map<Integer, Pools> RUNS = new ConcurrentHashMap<>();

    static {
        ThreadManager.onCleanup(id -> {
            Pools p = RUNS.remove(id);
            if (p != null) {
                p.all.forEach(ExecutorService::shutdownNow);
            }
        });
    }

    private PhantomExecutors() {
    }

    private static Pools pools() {
        int id = PilotUtil.getPilotID();
        Pools p = RUNS.computeIfAbsent(id, k -> new Pools());
        if (PilotRuns.isAborted(id)) {
            RUNS.remove(id);
            PilotRuns.checkAborted();
        }
        return p;
    }

    /** Hook after a constructor or factory method. A pool that a run creates belongs to the run. */
    public static <E> E created(E executor) {
        if (executor instanceof ExecutorService && PilotUtil.isDryRun()) {
            State.own(executor);
            pools().all.add((ExecutorService) executor);
        }
        return executor;
    }

    /**
     * The executor that a phantom thread uses instead of e.
     *
     * An executor of the target system runs its own code first. This method is called again when that
     * code hands the task to a pool of the Java library.
     */
    public static Executor of(Executor e) {
        return !PilotUtil.isDryRun() || State.isOwned(e) || !isLibraryPool(e) || overridesExecute(e.getClass())
                ? e : shadow(e);
    }

    public static ScheduledExecutorService of(ScheduledExecutorService e) {
        return !PilotUtil.isDryRun() || State.isOwned(e) || !isLibraryPool(e)
                ? e : (ScheduledExecutorService) shadow(e);
    }

    /**
     * Hook for super.execute(r) in a subclass of ThreadPoolExecutor.
     *
     * @return whether the task was handed to a pool of the run
     */
    public static boolean redirected(ThreadPoolExecutor e, Runnable r) {
        if (!PilotUtil.isDryRun() || State.isOwned(e)) {
            return false;
        }
        Runnable w = PhantomTask.wrap(r, PhantomTask.Kind.RUNNABLE);
        try {
            shadow(e).execute(w);
        } catch (RuntimeException | Error x) {
            PhantomTask.discard(w);
            throw x;
        }
        return true;
    }

    private static boolean isLibraryPool(Executor e) {
        return e instanceof ThreadPoolExecutor || e instanceof ForkJoinPool
                || e instanceof ExecutorService && e.getClass().getName().startsWith("java.");
    }

    private static boolean overridesExecute(Class<?> c) {
        for (; !c.getName().startsWith("java."); c = c.getSuperclass()) {
            try {
                c.getDeclaredMethod("execute", Runnable.class);
                return State.isInstrumented(c);
            } catch (NoSuchMethodException e) {
                // continue with the superclass
            }
        }
        return false;
    }

    /** The pool of the run for a pool of production, also if the run has shut it down. */
    public static ExecutorService shadow(Executor e) {
        return pools().shadows.computeIfAbsent(e, () -> {
            ExecutorService s = create(e);
            pools().all.add(s);
            return s;
        });
    }

    private static ExecutorService create(Executor e) {
        Executor real = unwrap(e);
        ThreadPoolExecutor s;
        if (real instanceof ScheduledThreadPoolExecutor) {
            s = new ScheduledThreadPoolExecutor(Math.max(1, ((ThreadPoolExecutor) real).getCorePoolSize()), names(real));
            s.setKeepAliveTime(KEEP_ALIVE_SECONDS, TimeUnit.SECONDS);
        } else if (real instanceof ThreadPoolExecutor) {
            ThreadPoolExecutor p = (ThreadPoolExecutor) real;
            s = new ThreadPoolExecutor(p.getCorePoolSize(), p.getMaximumPoolSize(), KEEP_ALIVE_SECONDS,
                    TimeUnit.SECONDS, queueLike(p.getQueue()), names(real));
            RejectedExecutionHandler h = p.getRejectedExecutionHandler();
            if (!(h instanceof ThreadPoolExecutor.DiscardPolicy)
                    && !(h instanceof ThreadPoolExecutor.DiscardOldestPolicy)) {
                s.setRejectedExecutionHandler(h);
            }
        } else {
            int n = real instanceof ForkJoinPool ? ((ForkJoinPool) real).getParallelism() + 1 : 1;
            s = new ThreadPoolExecutor(n, n, KEEP_ALIVE_SECONDS, TimeUnit.SECONDS, new LinkedBlockingQueue<>(),
                    names(real));
        }
        s.allowCoreThreadTimeOut(true);
        if (e instanceof ExecutorService && ((ExecutorService) e).isShutdown()) {
            s.shutdown();
        }
        return s;
    }

    private static BlockingQueue<Runnable> queueLike(BlockingQueue<Runnable> q) {
        if (q instanceof SynchronousQueue) {
            return new SynchronousQueue<>();
        }
        long capacity = (long) q.size() + q.remainingCapacity();
        // Not a priority queue, because its comparator may not support the wrapped tasks.
        return new LinkedBlockingQueue<>((int) Math.max(1, Math.min(Integer.MAX_VALUE, capacity)));
    }

    /** Executors.newSingleThreadExecutor() and others return a wrapper. */
    private static Executor unwrap(Executor e) {
        if (e.getClass().getName().startsWith("java.util.concurrent.Executors$")) {
            for (Class<?> c = e.getClass(); c != Object.class; c = c.getSuperclass()) {
                try {
                    Field f = c.getDeclaredField("e");
                    f.setAccessible(true);
                    return unwrap((Executor) f.get(e));
                } catch (NoSuchFieldException x) {
                    // declared by a superclass
                } catch (IllegalAccessException x) {
                    LOG.warn("Cannot look into {}", e.getClass(), x);
                }
            }
        }
        return e;
    }

    private static ThreadFactory names(Executor e) {
        String prefix = "pilot-" + PilotUtil.getPilotID() + "-" + e.getClass().getSimpleName() + "@"
                + Integer.toHexString(System.identityHashCode(e)) + "-thread-";
        AtomicInteger n = new AtomicInteger();
        ClassLoader loader = Thread.currentThread().getContextClassLoader();
        return r -> {
            Thread t = new Thread(r, prefix + n.incrementAndGet());
            t.setDaemon(true);
            t.setContextClassLoader(loader);
            return t;
        };
    }
}
