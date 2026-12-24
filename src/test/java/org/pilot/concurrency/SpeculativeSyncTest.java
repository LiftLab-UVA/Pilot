package org.pilot.concurrency;

import io.opentelemetry.context.Context;
import org.junit.Test;
import org.pilot.PilotUtil;
import org.pilot.State;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

import static org.junit.Assert.*;

public class SpeculativeSyncTest {
    private static final LocalRegistry REGISTRY = new LocalRegistry();

    static {
        ThreadManager.setRegistry(REGISTRY);
    }

    private final int pilot = REGISTRY.createRun(org.pilot.Policy.defaults());

    private interface Body {
        void run() throws Exception;
    }

    private Thread start(boolean phantom, AtomicReference<Throwable> err, Body body) {
        Runnable r = () -> {
            try {
                body.run();
            } catch (Throwable t) {
                err.compareAndSet(null, t);
            }
        };
        Thread t = new Thread(phantom ? PilotUtil.getPilotContextInternal(Context.root(), pilot).wrap(r) : r);
        t.setDaemon(true);
        t.start();
        return t;
    }

    private static void join(Thread t) throws InterruptedException {
        t.join(5000);
        assertFalse("thread is stuck", t.isAlive());
    }

    @Test
    public void contendingProductionThreadsDoNotAbort() throws Exception {
        ReentrantLockWrapper lock = new ReentrantLockWrapper();
        AtomicReference<Throwable> err = new AtomicReference<>();
        int[] n = {0};
        Thread[] ts = new Thread[4];
        for (int i = 0; i < ts.length; i++) {
            ts[i] = start(false, err, () -> {
                for (int k = 0; k < 20000; k++) {
                    lock.lock();
                    try {
                        n[0]++;
                    } finally {
                        lock.unlock();
                    }
                }
            });
        }
        for (Thread t : ts) {
            join(t);
        }
        assertNull(err.get());
        assertEquals(80000, n[0]);
        assertFalse(lock.isLocked());
    }

    @Test
    public void phantomsExcludeEachOther() throws Exception {
        ReentrantLockWrapper lock = new ReentrantLockWrapper();
        AtomicReference<Throwable> err = new AtomicReference<>();
        int[] n = {0};
        Thread[] ts = new Thread[4];
        for (int i = 0; i < ts.length; i++) {
            ts[i] = start(true, err, () -> {
                for (int k = 0; k < 2000; k++) {
                    lock.lock();
                    lock.lock();
                    try {
                        n[0]++;
                    } finally {
                        lock.unlock();
                        lock.unlock();
                    }
                }
            });
        }
        for (Thread t : ts) {
            join(t);
        }
        assertNull(err.get());
        assertEquals(8000, n[0]);
        assertFalse(PilotRuns.isAborted(pilot));
    }

    @Test
    public void phantomWaitsForProductionHolder() throws Exception {
        ReentrantLockWrapper lock = new ReentrantLockWrapper();
        AtomicReference<Throwable> err = new AtomicReference<>();
        AtomicBoolean entered = new AtomicBoolean();
        lock.lock();
        Thread p = start(true, err, () -> {
            assertFalse(lock.tryLock());
            assertFalse(lock.tryLock(20, TimeUnit.MILLISECONDS));
            lock.lock();
            entered.set(true);
            lock.unlock();
        });
        Thread.sleep(200);
        assertFalse(entered.get());
        lock.unlock();
        join(p);
        assertNull(err.get());
        assertTrue(entered.get());
        assertFalse(PilotRuns.isAborted(pilot));
    }

    /** Production enters while a phantom is inside; the phantom then runs the given code. */
    private Throwable phantomAfterConflict(Body body) throws Exception {
        ReentrantLockWrapper lock = new ReentrantLockWrapper();
        AtomicReference<Throwable> err = new AtomicReference<>();
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch go = new CountDownLatch(1);
        Thread p = start(true, err, () -> {
            lock.lock();
            try {
                State.lock(this);
                State.unlock(this);
                held.countDown();
                go.await();
                body.run();
            } finally {
                lock.unlock();
            }
            lock.lock();
            lock.unlock();
        });
        held.await();
        assertTrue("production is not blocked", lock.tryLock());
        lock.unlock();
        go.countDown();
        join(p);
        return err.get();
    }

    @Test
    public void conflictAbortsBeforePhantomCopiesInconsistentState() throws Exception {
        Throwable t = phantomAfterConflict(() -> {
            State.lock(this); // the check that an accessor makes before it copies a field
            fail("copied state that production may be changing");
        });
        assertTrue(String.valueOf(t), t instanceof PilotAbortedError);
        assertTrue(PilotRuns.isAborted(pilot));
    }

    @Test
    public void conflictWithoutFurtherCopiesIsHarmless() throws Exception {
        assertNull(phantomAfterConflict(() -> { }));
        assertFalse(PilotRuns.isAborted(pilot));
    }

    @Test
    public void phantomSignalDoesNotWakeProduction() throws Exception {
        ReentrantLockWrapper lock = new ReentrantLockWrapper();
        Condition cond = lock.newCondition();
        AtomicReference<Throwable> err = new AtomicReference<>();
        AtomicBoolean woken = new AtomicBoolean();
        Thread o = start(false, err, () -> {
            lock.lock();
            try {
                cond.await();
                woken.set(true);
            } finally {
                lock.unlock();
            }
        });
        Thread.sleep(100);
        join(start(true, err, () -> {
            lock.lock();
            cond.signalAll();
            lock.unlock();
        }));
        Thread.sleep(100);
        assertFalse(woken.get());
        lock.lock();
        cond.signalAll();
        lock.unlock();
        join(o);
        assertTrue(woken.get());
        assertNull(err.get());
    }

    @Test
    public void phantomsUseConditionAmongThemselves() throws Exception {
        ReentrantLockWrapper lock = new ReentrantLockWrapper();
        Condition cond = lock.newCondition();
        AtomicReference<Throwable> err = new AtomicReference<>();
        boolean[] ready = {false};
        Thread w = start(true, err, () -> {
            lock.lock();
            try {
                assertFalse(cond.await(10, TimeUnit.MILLISECONDS));
                while (!ready[0]) {
                    cond.await();
                }
                assertTrue(lock.isHeldByCurrentThread());
            } finally {
                lock.unlock();
            }
        });
        Thread.sleep(100);
        join(start(true, err, () -> {
            lock.lock();
            ready[0] = true;
            cond.signal();
            lock.unlock();
        }));
        join(w);
        assertNull(err.get());
    }

    @Test
    public void latchIsIsolated() throws Exception {
        CountDownLatchWrapper latch = new CountDownLatchWrapper(2);
        AtomicReference<Throwable> err = new AtomicReference<>();
        Thread w = start(true, err, latch::await);
        latch.countDown();
        join(start(true, err, latch::countDown));
        join(w);
        assertNull(err.get());
        assertEquals(1, latch.getCount());
        assertFalse(latch.await(10, TimeUnit.MILLISECONDS));
    }

    @Test
    public void readWriteLock() throws Exception {
        ReentrantReadWriteLockWrapper rw = new ReentrantReadWriteLockWrapper(true);
        AtomicReference<Throwable> err = new AtomicReference<>();
        rw.readLock().lock();
        join(start(true, err, () -> {
            assertFalse(rw.writeLock().tryLock());
            assertTrue(rw.readLock().tryLock());
            rw.readLock().unlock();
        }));
        rw.readLock().unlock();
        join(start(true, err, () -> {
            rw.writeLock().lock();
            rw.readLock().lock();
            rw.writeLock().unlock();
            rw.readLock().unlock();
        }));
        assertNull(err.get());
        assertFalse(PilotRuns.isAborted(pilot));
        CountDownLatch held = new CountDownLatch(1);
        CountDownLatch go = new CountDownLatch(1);
        Thread p = start(true, err, () -> {
            rw.writeLock().lock();
            held.countDown();
            go.await();
            State.lock(this);
        });
        held.await();
        assertTrue(rw.readLock().tryLock());
        rw.readLock().unlock();
        go.countDown();
        join(p);
        assertTrue(PilotRuns.isAborted(pilot));
    }

    @Test
    public void monitors() throws Exception {
        Object o = new Object();
        AtomicReference<Throwable> err = new AtomicReference<>();
        AtomicBoolean entered = new AtomicBoolean();
        Thread p;
        synchronized (o) {
            p = start(true, err, () -> {
                LockManager.phantomEnter(o);
                entered.set(true);
                LockManager.phantomExit(o);
            });
            Thread.sleep(100);
            assertFalse(entered.get());
        }
        join(p);
        assertTrue(entered.get());
        boolean[] ready = {false};
        Thread w = start(true, err, () -> {
            LockManager.phantomEnter(o);
            while (!ready[0]) {
                LockManager.phantomWait(o);
            }
            LockManager.phantomExit(o);
        });
        join(start(true, err, () -> {
            LockManager.phantomEnter(o);
            ready[0] = true;
            LockManager.phantomNotifyAll(o);
            LockManager.phantomExit(o);
        }));
        join(w);
        assertNull(err.get());
    }

    /** Hand-instrumented version of what the engine generates. */
    public static class Worker {
        final ReentrantLock lock = new ReentrantLockWrapper();
        final Condition cond = lock.newCondition();
        final AtomicInteger prefix = new AtomicInteger();
        final AtomicReference<String> production = new AtomicReference<>();
        final AtomicReference<String> pilot = new AtomicReference<>();

        public void run(int x) throws InterruptedException {
            if (PilotUtil.isDryRun()) {
                run$pilot(x);
                return;
            }
            prefix.incrementAndGet();
            int y = x * 2;
            Checkpoint.push(Worker.class, "run$pilot(I)V", this, 1, Checkpoint.CALL | Checkpoint.ROOT,
                    new Object[]{x, y});
            try {
                step("a" + y);
            } finally {
                Checkpoint.pop();
            }
            production.set("done" + y);
        }

        private void run$pilot(int x) throws InterruptedException {
            int y;
            Object[] s = Checkpoint.resume(Worker.class, "run$pilot(I)V");
            String arg;
            if (s != null) {
                assertEquals(1, Checkpoint.resumeCallSite());
                x = (Integer) s[0];
                y = (Integer) s[1];
                arg = null;
            } else {
                prefix.incrementAndGet();
                y = x * 2;
                arg = "a" + y;
            }
            step(arg);
            pilot.set(x + "/" + y + "/" + pilot.get());
        }

        private void step(String arg) throws InterruptedException {
            if (PilotUtil.isDryRun()) {
                step$pilot(arg);
                return;
            }
            lock.lock();
            try {
                Checkpoint.push(Worker.class, "step$pilot(Ljava/lang/String;)V", this, 7, Checkpoint.SIGNAL,
                        new Object[]{arg});
                try {
                    cond.await();
                } finally {
                    Checkpoint.pop();
                }
            } finally {
                lock.unlock();
            }
        }

        private void step$pilot(String arg) throws InterruptedException {
            Object[] s = Checkpoint.resume(Worker.class, "step$pilot(Ljava/lang/String;)V");
            if (s != null) {
                assertEquals(7, Checkpoint.resumeCallSite());
                arg = (String) s[0];
            } else {
                lock.lock();
            }
            try {
                cond.await();
                assertTrue(lock.isHeldByCurrentThread());
                pilot.set(arg);
            } finally {
                lock.unlock();
            }
        }
    }

    @Test
    public void microForkContinuesBlockedThread() throws Exception {
        Worker w = new Worker();
        AtomicReference<Throwable> err = new AtomicReference<>();
        Thread o = start(false, err, () -> w.run(21));
        Thread.sleep(100);
        AtomicReference<Thread> phantom = new AtomicReference<>();
        join(start(true, err, () -> phantom.set(
                MicroFork.fork(MicroFork.capture(o), true, Context.current()))));
        assertNull(err.get());
        assertNotNull(phantom.get());
        join(phantom.get());
        assertEquals("21/42/a42", w.pilot.get());
        assertEquals("prefix must not be replayed", 1, w.prefix.get());
        assertNull(w.production.get());
        assertTrue(o.isAlive());
        w.lock.lock();
        w.cond.signal();
        w.lock.unlock();
        join(o);
        assertEquals("done42", w.production.get());
    }
}
