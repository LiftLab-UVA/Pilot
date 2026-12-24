package org.pilot.hooks;

import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import org.pilot.PilotConfig;
import org.pilot.PilotUtil;
import org.pilot.State;
import org.pilot.concurrency.PhantomExecutors;
import org.pilot.concurrency.PhantomTask;
import org.pilot.concurrency.PhantomTask.Kind;
import org.pilot.concurrency.QueueWaiters;
import org.pilot.concurrency.ThreadManager;
import org.pilot.trace.Recording;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionService;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.Future;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

/**
 * Replacements for the methods of executors and futures. Tasks carry the context of the run and
 * execute on pools of the run, see {@link PhantomExecutors}. Operations of a run on an executor of
 * production, such as a shutdown, only apply to the corresponding pool of the run.
 */
public final class PilotExecutors {
    private PilotExecutors() {
    }

    private interface Handover<T, R> {
        R to(T task) throws InterruptedException;
    }

    /** Passes a wrapped task to the executor, and deregisters it if the executor rejects it. */
    private static <T, R> R give(T task, Handover<T, R> executor) {
        try {
            return executor.to(task);
        } catch (RuntimeException | Error e) {
            PhantomTask.discard(task);
            throw e;
        } catch (InterruptedException e) {
            throw new AssertionError(e);
        }
    }

    private static ExecutorService pool(ExecutorService e) {
        return (ExecutorService) PhantomExecutors.of(e);
    }

    public static void execute(Executor e, Runnable r) {
        Runnable task = PhantomTask.wrap(r, Kind.RUNNABLE);
        give(task, t -> {
            PhantomExecutors.of(e).execute(t);
            return null;
        });
    }

    public static Future<?> submit(ExecutorService e, Runnable r) {
        Runnable task = PhantomTask.wrap(r, Kind.RUNNABLE);
        return PhantomTask.track(give(task, t -> pool(e).submit(t)), task);
    }

    public static <T> Future<T> submit(ExecutorService e, Runnable r, T result) {
        Runnable task = PhantomTask.wrap(r, Kind.RUNNABLE);
        return PhantomTask.track(give(task, t -> pool(e).submit(t, result)), task);
    }

    public static <T> Future<T> submit(ExecutorService e, Callable<T> c) {
        Callable<T> task = PhantomTask.wrap(c, Kind.CALLABLE);
        return PhantomTask.track(give(task, t -> pool(e).submit(t)), task);
    }

    public static <T> Future<T> submit(CompletionService<T> e, Callable<T> c) {
        Callable<T> task = PhantomTask.wrap(c, Kind.CALLABLE);
        return PhantomTask.track(give(task, e::submit), task);
    }

    public static <T> Future<T> submit(CompletionService<T> e, Runnable r, T result) {
        Runnable task = PhantomTask.wrap(r, Kind.RUNNABLE);
        return PhantomTask.track(give(task, t -> e.submit(t, result)), task);
    }

    /** For the constructor of ExecutorCompletionService, which calls the executor itself. */
    public static Executor forCompletionService(Executor e) {
        return PhantomExecutors.of(e);
    }

    // ---- scheduled tasks ----

    /** A run does not wait for the start of tasks that are due much later, such as auto commits. */
    private static Kind kind(long delay, TimeUnit unit, Kind soon, Kind late) {
        return unit.toMillis(delay) <= PilotConfig.scheduleWaitMillis() ? soon : late;
    }

    public static ScheduledFuture<?> schedule(ScheduledExecutorService e, Runnable r, long delay, TimeUnit unit) {
        Runnable task = PhantomTask.wrap(r, kind(delay, unit, Kind.DELAYED_RUNNABLE, Kind.DETACHED_RUNNABLE));
        return PhantomTask.track(give(task, t -> PhantomExecutors.of(e).schedule(t, delay, unit)), task);
    }

    public static <T> ScheduledFuture<T> schedule(ScheduledExecutorService e, Callable<T> c, long delay,
                                                  TimeUnit unit) {
        Callable<T> task = PhantomTask.wrap(c, kind(delay, unit, Kind.DELAYED_CALLABLE, Kind.DETACHED_CALLABLE));
        return PhantomTask.track(give(task, t -> PhantomExecutors.of(e).schedule(t, delay, unit)), task);
    }

    /** Periodic tasks do not end by themselves, so a run waits only for tasks that are executing. */
    public static ScheduledFuture<?> scheduleAtFixedRate(ScheduledExecutorService e, Runnable r, long initial,
                                                         long period, TimeUnit unit) {
        Runnable task = PhantomTask.wrap(r, Kind.DETACHED_RUNNABLE);
        return PhantomTask.track(PhantomExecutors.of(e).scheduleAtFixedRate(task, initial, period, unit), task);
    }

    public static ScheduledFuture<?> scheduleWithFixedDelay(ScheduledExecutorService e, Runnable r, long initial,
                                                            long delay, TimeUnit unit) {
        Runnable task = PhantomTask.wrap(r, Kind.DETACHED_RUNNABLE);
        return PhantomTask.track(PhantomExecutors.of(e).scheduleWithFixedDelay(task, initial, delay, unit), task);
    }

    // ---- several tasks ----

    private static <T> Collection<? extends Callable<T>> wrapAll(Collection<? extends Callable<T>> tasks) {
        if (!PilotUtil.isDryRun() && !Recording.isRecorded()) {
            return tasks;
        }
        List<Callable<T>> wrapped = new ArrayList<>();
        for (Callable<T> c : tasks) {
            wrapped.add(PhantomTask.wrap(c, Kind.CALLABLE));
        }
        return wrapped;
    }

    private static void discardAll(Collection<?> tasks) {
        if (PilotUtil.isDryRun()) {
            tasks.forEach(PhantomTask::discard); // the tasks that have not run
        }
    }

    public static <T> List<Future<T>> invokeAll(ExecutorService e, Collection<? extends Callable<T>> tasks)
            throws InterruptedException {
        Collection<? extends Callable<T>> w = wrapAll(tasks);
        try {
            return pool(e).invokeAll(w);
        } finally {
            discardAll(w);
        }
    }

    public static <T> List<Future<T>> invokeAll(ExecutorService e, Collection<? extends Callable<T>> tasks,
                                                long timeout, TimeUnit unit) throws InterruptedException {
        Collection<? extends Callable<T>> w = wrapAll(tasks);
        try {
            return pool(e).invokeAll(w, timeout, unit);
        } finally {
            discardAll(w);
        }
    }

    public static <T> T invokeAny(ExecutorService e, Collection<? extends Callable<T>> tasks)
            throws InterruptedException, ExecutionException {
        Collection<? extends Callable<T>> w = wrapAll(tasks);
        try {
            return pool(e).invokeAny(w);
        } finally {
            discardAll(w);
        }
    }

    public static <T> T invokeAny(ExecutorService e, Collection<? extends Callable<T>> tasks, long timeout,
                                  TimeUnit unit) throws InterruptedException, ExecutionException, TimeoutException {
        Collection<? extends Callable<T>> w = wrapAll(tasks);
        try {
            return pool(e).invokeAny(w, timeout, unit);
        } finally {
            discardAll(w);
        }
    }

    // ---- futures ----

    /** Futures of production that a run has cancelled in its own view. */
    private static final Map<Integer, Set<Future<?>>> CANCELLED = new ConcurrentHashMap<>();

    static {
        ThreadManager.onCleanup(CANCELLED::remove);
    }

    private static boolean cancelledByRun(Future<?> f) {
        return PilotUtil.isDryRun()
                && CANCELLED.getOrDefault(PilotUtil.getPilotID(), Collections.emptySet()).contains(f);
    }

    public static boolean cancel(Future<?> f, boolean mayInterrupt) {
        if (!PilotUtil.isDryRun()) {
            return f.cancel(mayInterrupt);
        }
        if (f instanceof CompletableFuture) { // the run has its own copy
            boolean cancelled = f.cancel(mayInterrupt);
            QueueWaiters.changed(f);
            return cancelled;
        }
        if (!PhantomTask.isTracked(f)) {
            return !f.isDone() && CANCELLED.computeIfAbsent(PilotUtil.getPilotID(),
                    k -> ConcurrentHashMap.newKeySet()).add(f);
        }
        boolean cancelled = f.cancel(mayInterrupt);
        if (cancelled) {
            PhantomTask.cancelled(f);
        }
        return cancelled;
    }

    public static boolean isCancelled(Future<?> f) {
        return cancelledByRun(f) || f.isCancelled();
    }

    public static boolean isDone(Future<?> f) {
        return cancelledByRun(f) || f.isDone();
    }

    private interface Get<T> {
        T from(Future<T> f) throws InterruptedException, ExecutionException, TimeoutException;
    }

    /** Prepares a wait for a CompletableFuture, which may depend on another production thread. */
    private static <T> T await(Future<T> f, Get<T> get)
            throws InterruptedException, ExecutionException, TimeoutException {
        if (PilotUtil.isDryRun()) {
            if (cancelledByRun(f)) {
                throw new CancellationException();
            }
            QueueWaiters.resumed();
            return get.from(f);
        }
        if (!(f instanceof CompletableFuture) || f.isDone()) {
            return get.from(f);
        }
        Object n = QueueWaiters.enter(f);
        try {
            return get.from(f);
        } finally {
            QueueWaiters.leave(f, n);
        }
    }

    public static <T> T get(Future<T> f) throws InterruptedException, ExecutionException {
        try {
            return await(f, Future::get);
        } catch (TimeoutException e) {
            throw new AssertionError(e);
        }
    }

    public static <T> T get(Future<T> f, long timeout, TimeUnit unit)
            throws InterruptedException, ExecutionException, TimeoutException {
        return await(f, x -> x.get(timeout, unit));
    }

    public static <T> T join(CompletableFuture<T> f) {
        try {
            return await(f, x -> ((CompletableFuture<T>) x).join());
        } catch (InterruptedException | ExecutionException | TimeoutException e) {
            throw new AssertionError(e);
        }
    }

    public static <T> boolean complete(CompletableFuture<T> f, T value) {
        boolean completed = f.complete(value);
        QueueWaiters.changed(f);
        return completed;
    }

    public static <T> boolean completeExceptionally(CompletableFuture<T> f, Throwable t) {
        boolean completed = f.completeExceptionally(t);
        QueueWaiters.changed(f);
        return completed;
    }

    public static <T> CompletableFuture<T> supplyAsync(Supplier<T> s) {
        return PilotUtil.isDryRun() ? supplyAsync(s, ForkJoinPool.commonPool()) : CompletableFuture.supplyAsync(Recording.wrap(s));
    }

    public static <T> CompletableFuture<T> supplyAsync(Supplier<T> s, Executor e) {
        return CompletableFuture.supplyAsync(s, inContext(e));
    }

    public static CompletableFuture<Void> runAsync(Runnable r) {
        return PilotUtil.isDryRun() ? runAsync(r, ForkJoinPool.commonPool()) : CompletableFuture.runAsync(Recording.wrap(r));
    }

    public static CompletableFuture<Void> runAsync(Runnable r, Executor e) {
        return CompletableFuture.runAsync(r, inContext(e));
    }

    /** An executor for the stages of a future, whose tasks belong to the current run or recovery. */
    static Executor inContext(Executor e) {
        if (!PilotUtil.isDryRun()) {
            return Recording.wrap(e);
        }
        Context ctx = Context.current();
        return r -> {
            try (Scope ignored = ctx.makeCurrent()) {
                execute(e, r);
            }
        };
    }

    // ---- life cycle ----

    /** The pool whose state is returned: that of the run, if e belongs to production. */
    private static ExecutorService mine(ExecutorService e) {
        return !PilotUtil.isDryRun() || State.isOwned(e) ? e : PhantomExecutors.shadow(e);
    }

    public static void shutdown(ExecutorService e) {
        mine(e).shutdown();
    }

    public static List<Runnable> shutdownNow(ExecutorService e) {
        List<Runnable> waiting = mine(e).shutdownNow();
        if (PilotUtil.isDryRun()) {
            PhantomTask.discardAll(waiting);
        }
        return waiting;
    }

    public static boolean isShutdown(ExecutorService e) {
        return mine(e).isShutdown();
    }

    public static boolean isTerminated(ExecutorService e) {
        return mine(e).isTerminated();
    }

    public static boolean awaitTermination(ExecutorService e, long timeout, TimeUnit unit)
            throws InterruptedException {
        return mine(e).awaitTermination(timeout, unit);
    }

    public static BlockingQueue<Runnable> getQueue(ThreadPoolExecutor e) {
        ExecutorService s = mine(e);
        return s instanceof ThreadPoolExecutor ? ((ThreadPoolExecutor) s).getQueue() : e.getQueue();
    }

    public static int getActiveCount(ThreadPoolExecutor e) {
        ExecutorService s = mine(e);
        return s instanceof ThreadPoolExecutor ? ((ThreadPoolExecutor) s).getActiveCount() : e.getActiveCount();
    }

    // ---- factories ----

    public static ExecutorService newFixedThreadPool(int n) {
        return PhantomExecutors.created(Executors.newFixedThreadPool(n));
    }

    public static ExecutorService newFixedThreadPool(int n, ThreadFactory f) {
        return PhantomExecutors.created(Executors.newFixedThreadPool(n, f));
    }

    public static ExecutorService newSingleThreadExecutor() {
        return PhantomExecutors.created(Executors.newSingleThreadExecutor());
    }

    public static ExecutorService newSingleThreadExecutor(ThreadFactory f) {
        return PhantomExecutors.created(Executors.newSingleThreadExecutor(f));
    }

    public static ExecutorService newCachedThreadPool() {
        return PhantomExecutors.created(Executors.newCachedThreadPool());
    }

    public static ExecutorService newCachedThreadPool(ThreadFactory f) {
        return PhantomExecutors.created(Executors.newCachedThreadPool(f));
    }

    public static ExecutorService newWorkStealingPool() {
        return PhantomExecutors.created(Executors.newWorkStealingPool());
    }

    public static ExecutorService newWorkStealingPool(int n) {
        return PhantomExecutors.created(Executors.newWorkStealingPool(n));
    }

    public static ScheduledExecutorService newScheduledThreadPool(int n) {
        return PhantomExecutors.created(Executors.newScheduledThreadPool(n));
    }

    public static ScheduledExecutorService newScheduledThreadPool(int n, ThreadFactory f) {
        return PhantomExecutors.created(Executors.newScheduledThreadPool(n, f));
    }

    public static ScheduledExecutorService newSingleThreadScheduledExecutor() {
        return PhantomExecutors.created(Executors.newSingleThreadScheduledExecutor());
    }

    public static ScheduledExecutorService newSingleThreadScheduledExecutor(ThreadFactory f) {
        return PhantomExecutors.created(Executors.newSingleThreadScheduledExecutor(f));
    }

    public static ExecutorService unconfigurableExecutorService(ExecutorService e) {
        ExecutorService u = Executors.unconfigurableExecutorService(e);
        return PilotUtil.isDryRun() && State.isOwned(e) ? PhantomExecutors.created(u) : u;
    }
}
