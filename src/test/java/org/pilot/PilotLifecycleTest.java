package org.pilot;

import io.opentelemetry.context.Context;
import org.junit.BeforeClass;
import org.junit.Test;
import org.pilot.concurrency.PhantomTask;
import org.pilot.concurrency.LocalRegistry;
import org.pilot.concurrency.ThreadManager;
import org.pilot.hooks.PilotExecutors;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;

public class PilotLifecycleTest {
    private static final LocalRegistry REGISTRY = new LocalRegistry();

    @BeforeClass
    public static void setUp() throws Exception {
        System.setProperty("pilot.timeout.ms", "2000");
        System.setProperty("pilot.trace.file",
                java.nio.file.Files.createTempFile("pilot-trace", ".txt").toString());
        ThreadManager.setRegistry(REGISTRY);
    }

    private static Runnable wrap(Runnable r) {
        return PhantomTask.wrap(r, PhantomTask.Kind.RUNNABLE);
    }

    private static STATUS run(Runnable r) {
        return PilotUtil.waitUntilPilotExecutionFinished(PilotUtil.start(r));
    }

    @Test
    public void modeAndIds() {
        AtomicInteger id = new AtomicInteger();
        assertEquals(STATUS.SUCCESS, run(() -> id.set(PilotUtil.getPilotID())));
        assertTrue(id.get() > 0);
        assertFalse(PilotUtil.isDryRun());
    }

    @Test
    public void escapingAndReportedErrorsFailTheRun() {
        assertEquals(STATUS.FAIL, run(() -> {
            throw new NullPointerException("boom");
        }));
        assertEquals(STATUS.FAIL, run(() -> PilotUtil.error(new RuntimeException("caught by the application"))));
    }

    @Test
    public void waitsForTasksQueuedOnPooledThreads() {
        ExecutorService pool = Executors.newSingleThreadExecutor();
        AtomicBoolean done = new AtomicBoolean();
        AtomicBoolean phantom = new AtomicBoolean();
        pool.execute(() -> sleep(300)); // a production task earlier in the queue
        assertEquals(STATUS.SUCCESS, run(() -> pool.execute(wrap(() -> {
            sleep(100);
            phantom.set(PilotUtil.isDryRun());
            done.set(true);
        }))));
        assertTrue("the run ended before its queued task", done.get());
        assertTrue(phantom.get());
        AtomicBoolean leaked = new AtomicBoolean(true);
        pool.execute(() -> leaked.set(PilotUtil.isDryRun()));
        pool.shutdown();
        assertTrue(await(pool));
        assertFalse("the pooled thread stayed in pilot mode", leaked.get());
    }

    @Test
    public void errorInPooledTaskFailsTheRun() {
        ExecutorService pool = Executors.newSingleThreadExecutor();
        assertEquals(STATUS.FAIL, run(() -> PilotExecutors.submit(pool, (Runnable) () -> {
            throw new IllegalStateException("swallowed by the Future");
        })));
        pool.shutdownNow();
    }

    /** Recovery code may retry after a failed Callable, so the exception alone does not fail the run. */
    @Test
    public void errorOfACallableBelongsToTheReaderOfItsFuture() {
        ExecutorService pool = Executors.newSingleThreadExecutor();
        java.util.concurrent.Callable<Object> failing = () -> {
            throw new java.io.IOException("not reachable");
        };
        assertEquals(STATUS.SUCCESS, run(() -> {
            try {
                PilotExecutors.submit(pool, failing).get();
                PilotUtil.error(new AssertionError("no exception"));
            } catch (java.util.concurrent.ExecutionException handled) {
                // the application retries
            } catch (InterruptedException e) {
                throw new IllegalStateException(e);
            }
        }));
        assertEquals(STATUS.FAIL, run(() -> {
            try {
                PilotExecutors.submit(pool, failing).get();
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }));
        pool.shutdownNow();
    }

    @Test
    public void aRunCannotShutDownAPoolOfProduction() {
        ExecutorService pool = Executors.newSingleThreadExecutor();
        assertEquals(STATUS.SUCCESS, run(() -> PilotExecutors.shutdownNow(pool)));
        assertFalse(pool.isShutdown());
        PilotExecutors.shutdownNow(pool);
        assertTrue(pool.isShutdown());
    }

    @Test
    public void aCancelledTaskDoesNotKeepTheRunAlive() {
        ExecutorService pool = Executors.newSingleThreadExecutor();
        assertEquals(STATUS.SUCCESS, run(() -> {
            PilotExecutors.execute(pool, () -> sleep(200));
            Runnable never = () -> PilotUtil.error(new AssertionError("ran"));
            PilotExecutors.cancel(PilotExecutors.submit(pool, never), false);
        }));
        pool.shutdownNow();
    }

    @Test
    public void startedThreadsArePartOfTheRun() {
        AtomicBoolean done = new AtomicBoolean();
        assertEquals(STATUS.SUCCESS, run(() -> PilotUtil.startThread(new Thread(() -> {
            sleep(200);
            done.set(PilotUtil.isDryRun());
        }))));
        assertTrue(done.get());
    }

    @Test
    public void timeoutInterruptsAndIsNotSuccess() throws Exception {
        CountDownLatch stopped = new CountDownLatch(1);
        assertEquals(STATUS.TIMEOUT, run(() -> {
            try {
                Thread.sleep(60_000);
            } catch (InterruptedException e) {
                stopped.countDown();
            }
        }));
        assertTrue(stopped.await(2, TimeUnit.SECONDS));
    }

    @Test
    public void abortIsNotSuccess() {
        Context ctx = PilotUtil.start(() -> sleep(60_000));
        PilotUtil.abort(ctx, "test");
        assertEquals(STATUS.ABORTED, PilotUtil.waitUntilPilotExecutionFinished(ctx));
    }

    @Test
    public void wrapIsIdentityInProduction() {
        Runnable r = () -> { };
        assertSame(r, wrap(r));
    }

    private static boolean await(ExecutorService pool) {
        try {
            return pool.awaitTermination(5, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            return false;
        }
    }

    private static void sleep(long ms) {
        try {
            Thread.sleep(ms);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Test
    public void cancellingAFutureOfProductionIsOnlySeenByTheRun() throws Exception {
        ExecutorService pool = Executors.newSingleThreadExecutor();
        java.util.concurrent.Future<?> f = pool.submit(() -> sleep(500));
        assertEquals(STATUS.SUCCESS, run(() -> {
            if (!PilotExecutors.cancel(f, true) || !PilotExecutors.isCancelled(f)) {
                PilotUtil.error(new AssertionError());
            }
        }));
        assertFalse(f.isCancelled());
        f.get();
        pool.shutdownNow();
    }

    @Test
    public void farAwayTasksDoNotDelayTheRun() {
        java.util.concurrent.ScheduledExecutorService pool = Executors.newScheduledThreadPool(1);
        assertEquals(STATUS.SUCCESS, run(() -> PilotExecutors.schedule(pool,
                (Runnable) () -> PilotUtil.error(new AssertionError()), 1, TimeUnit.HOURS)));
        pool.shutdownNow();
    }

    /** A run may be the first to start a cleaner thread or similar, which never ends. */
    @Test
    public void doesNotWaitForPeriodicWorkThatTheRunHasStarted() throws Exception {
        CountDownLatch stopped = new CountDownLatch(1);
        long start = System.nanoTime();
        assertEquals(STATUS.SUCCESS, run(() -> org.pilot.hooks.PilotThreads.start(new Thread(() -> {
            try {
                while (true) {
                    org.pilot.hooks.PilotThreads.sleep(60_000);
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } finally {
                stopped.countDown();
            }
        }))));
        assertTrue(System.nanoTime() - start < 5_000_000_000L);
        assertTrue("the thread is stopped with the run", stopped.await(5, TimeUnit.SECONDS));
    }

    /** Hands its remaining work to a new task. */
    private static final class Ping implements Runnable {
        final ExecutorService pool;
        final int left;
        final AtomicInteger started;

        Ping(ExecutorService pool, int left, AtomicInteger started) {
            this.pool = pool;
            this.left = left;
            this.started = started;
        }

        @Override
        public void run() {
            started.incrementAndGet();
            if (left > 0) {
                PilotExecutors.execute(pool, () -> PilotExecutors.execute(pool, new Ping(pool, left - 1, started)));
            }
        }
    }

    @Test
    public void aFeedbackLoopOfThreadsEndsTheRun() throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(2);
        AtomicInteger started = new AtomicInteger();
        Context endless = PilotUtil.start(new Ping(pool, Integer.MAX_VALUE, started));
        assertEquals(STATUS.ABORTED, PilotUtil.waitUntilPilotExecutionFinished(endless));
        assertEquals("pilot.max.spawn.repeats", 10, started.get());
        String reason = org.pilot.concurrency.PilotRuns.abortReason(PilotUtil.getPilotID(endless));
        assertTrue(reason, reason.contains("feedback loop") && reason.contains("Ping -> "));

        started.set(0);
        assertEquals("a few repetitions are fine", STATUS.SUCCESS, run(new Ping(pool, 5, started)));
        assertEquals(6, started.get());
        started.set(0);
        assertEquals("a loop that starts tasks is not a feedback loop", STATUS.SUCCESS, run(() -> {
            for (int i = 0; i < 50; i++) {
                PilotExecutors.execute(pool, new Ping(pool, 0, started));
            }
        }));
        assertEquals(50, started.get());
        pool.shutdown();
    }

    @Test
    public void aFeedbackLoopAcrossProcesses() {
        Context run = PilotUtil.newRun();
        int id = PilotUtil.getPilotID(run);
        String header = null;
        int hops = 0;
        try {
            for (; hops < 100; hops++) { // a request whose handler sends the same request
                try (io.opentelemetry.context.Scope ignored = PilotUtil.enterRemote(id, null, header, "GET /a")) {
                    header = org.pilot.concurrency.SpawnChain.header();
                }
            }
            fail("not detected");
        } catch (org.pilot.concurrency.PilotAbortedError e) {
            assertEquals(10, hops);
            assertTrue(e.getMessage(), e.getMessage().contains("GET /a -> GET /a"));
        }
        assertEquals(STATUS.ABORTED, PilotUtil.waitUntilPilotExecutionFinished(run));
    }

    @Test
    public void anIdleThreadWithNestedTasksDoesNotKeepTheRunAlive() {
        ExecutorService pool = Executors.newSingleThreadExecutor();
        AtomicBoolean cleaned = new AtomicBoolean();
        assertEquals(STATUS.SUCCESS, run(() -> PilotExecutors.execute(pool, () -> {
            Runnable inner = wrap(() -> {
                try {
                    org.pilot.hooks.PilotThreads.sleep(60_000); // for example the cleaner of a cache
                    cleaned.set(true);
                } catch (InterruptedException e) {
                    // the run is over
                }
            });
            inner.run();
        })));
        assertFalse(cleaned.get());
        pool.shutdownNow();
    }
}
