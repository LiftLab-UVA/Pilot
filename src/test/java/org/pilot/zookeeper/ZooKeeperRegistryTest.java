package org.pilot.zookeeper;

import io.opentelemetry.context.Context;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.Op;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooDefs.Ids;
import org.apache.zookeeper.data.Stat;
import org.junit.Test;
import org.pilot.PilotUtil;
import org.pilot.STATUS;
import org.pilot.State;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.*;

/** Runs under faults of ZooKeeper connections and of processes, and with many changes. */
public class ZooKeeperRegistryTest extends ZkFixture {
    @Test
    public void aLostConnectionDoesNotDecideARun() throws Exception {
        AtomicBoolean done = new AtomicBoolean();
        Context run = PilotUtil.start(() -> {
            try {
                Thread.sleep(1500);
            } catch (InterruptedException e) {
                return;
            }
            done.set(true);
        });
        Thread t = new Thread(() -> {
            for (int i = 0; i < 20; i++) {
                disconnect();
                try {
                    Thread.sleep(40);
                } catch (InterruptedException e) {
                    return;
                }
            }
        });
        t.start();
        assertEquals(STATUS.SUCCESS, PilotUtil.waitUntilPilotExecutionFinished(run));
        assertTrue(done.get());
        assertFalse(registry.isRunning(PilotUtil.getPilotID(run)));
        t.join();
    }

    @Test
    public void eventsArriveAfterDisconnects() throws Exception {
        String path = "/unstable" + System.nanoTime();
        create(path);
        BlockingQueue<String> seen = new LinkedBlockingQueue<>();
        pilot(() -> {
            Watcher w = new Watcher() {
                @Override
                public void process(WatchedEvent e) {
                    for (int i = 0; i < 100; i++) {
                        try {
                            seen.add(new String(ShadowZooKeeper.getData(zk, path, this, null)));
                            return;
                        } catch (KeeperException.ConnectionLossException x) {
                            // of the client of production, which the application has to handle
                        } catch (Exception x) {
                            PilotUtil.error(x);
                            return;
                        }
                    }
                }
            };
            ShadowZooKeeper.getData(zk, path, w, null);
            for (int i = 0; i < 6; i++) {
                disconnect();
                for (int j = 0; j < 20; j++) {
                    try {
                        set(path, i + "-" + j);
                    } catch (KeeperException.ConnectionLossException e) {
                        Thread.sleep(50);
                    }
                }
            }
            Thread.sleep(500);
            seen.clear();
            set(path, "stable");
            assertEquals("stable", seen.poll(20, TimeUnit.SECONDS));
        });
    }

    /** The run begins before the process is back in the overlay. */
    @Test
    public void eventsArriveRightAfterAnExpiredSession() throws Exception {
        for (int i = 0; i < 3; i++) {
            String path = "/expired" + System.nanoTime();
            create(path);
            server.closeSession(registry.client().getSessionId());
            BlockingQueue<String> seen = new LinkedBlockingQueue<>();
            pilot(() -> {
                ShadowZooKeeper.getData(zk, path, e -> seen.add(e.getType().name()), null);
                set(path, "changed");
                assertEquals("NodeDataChanged", seen.poll(20, TimeUnit.SECONDS));
            });
        }
    }

    /** The API works from every machine: one process observes and ends a run of another process. */
    @Test(timeout = 60_000)
    public void aRunIsControlledFromAnotherProcess() throws Exception {
        java.util.concurrent.CountDownLatch started = new java.util.concurrent.CountDownLatch(1);
        org.pilot.RunId run = org.pilot.Pilot.start(() -> {
            org.pilot.trace.TraceRecorder.enterMethod("step").close();
            started.countDown();
            org.pilot.concurrency.ThreadManager.sleep(50_000);
        }, org.pilot.Policy.defaults().timeBudget(40_000).maxThreads(7));
        started.await();
        try (ZooKeeperRegistry other = new ZooKeeperRegistry(connect, "operator")) {
            assertEquals(40_000, other.policy(run.asInt()).timeBudgetMillis());
            assertEquals(7, other.policy(run.asInt()).maxThreads());
            assertEquals(STATUS.RUNNING, other.result(run.asInt()).status);
            assertEquals(STATUS.ABORTED, other.finish(run.asInt(), STATUS.ABORTED, "by the: operator"));
        }
        assertEquals(STATUS.ABORTED, org.pilot.Pilot.waitFinishOrAbort(run));
        org.pilot.Summary s = org.pilot.Pilot.report(run);
        assertEquals("by the: operator", s.detail);
        assertEquals("{step=1}", s.coverage.toString());
        assertEquals(1, s.usage.size());
        assertTrue(s.toString(), s.durationMillis < 30_000);
    }

    /** Another process has no session when a run begins and when it changes something. */
    @Test
    public void aProcessThatIsAwayForAMomentGetsItsEvents() throws Exception {
        registry.client().create(ZkOverlay.NODES + "/away", null, org.apache.zookeeper.ZooDefs.Ids.OPEN_ACL_UNSAFE,
                org.apache.zookeeper.CreateMode.PERSISTENT);
        String path = "/away" + System.nanoTime();
        create(path);
        ZooKeeperRegistry[] back = new ZooKeeperRegistry[1];
        assertEquals(STATUS.SUCCESS, run(() -> {
            set(path, "changed");
            String inbox = ShadowZooKeeper.ROOT + "/" + PilotUtil.getPilotID() + "/e/away";
            assertEquals(1, registry.client().getChildren(inbox, false).size());
            List<String> work = registry.threads(PilotUtil.getPilotID());
            assertTrue(work.toString(), work.stream().anyMatch(w -> w.startsWith("event@away@")));
            back[0] = new ZooKeeperRegistry(connect, "away");
            for (String w : work) {
                if (w.startsWith("event@away@")) {
                    back[0].deregister(PilotUtil.getPilotID(), w);
                }
            }
        }));
        back[0].close();
        assertNull("leaves in an orderly way", registry.client().exists(ZkOverlay.NODES + "/away", false));
    }

    @Test
    public void processesThatHaveCrashedAreForgotten() throws Exception {
        System.setProperty("pilot.process.grace.ms", "300");
        try {
            registry.client().create(ZkOverlay.NODES + "/crashed", null,
                    org.apache.zookeeper.ZooDefs.Ids.OPEN_ACL_UNSAFE, org.apache.zookeeper.CreateMode.PERSISTENT);
            String path = "/crashed" + System.nanoTime();
            create(path);
            pilot(() -> set(path, "1"));
            pilot(() -> set(path, "2"));
            for (int i = 0; i < 100 && registry.client().exists(ZkOverlay.NODES + "/crashed", false) != null; i++) {
                Thread.sleep(20);
            }
            assertNull(registry.client().exists(ZkOverlay.NODES + "/crashed", false));
        } finally {
            System.clearProperty("pilot.process.grace.ms");
        }
    }

    /**
     * The run must not count as successful when the session with the registrations of its threads has
     * expired.
     */
    @Test
    public void anExpiredSessionIsNoSuccess() throws Exception {
        ZooKeeperRegistry controller = new ZooKeeperRegistry(connect, "controller");
        CountDownLatch end = new CountDownLatch(1);
        Context run = PilotUtil.start(() -> {
            try {
                end.await();
            } catch (InterruptedException e) {
                // stopped
            }
        });
        int id = PilotUtil.getPilotID(run);
        server.closeSession(registry.client().getSessionId());
        for (int i = 0; i < 20; i++) {
            List<String> work = controller.threads(id);
            assertEquals(1, work.size());
            assertEquals(Collections.emptyList(), controller.abandoned(work));
            Thread.sleep(100);
        }
        joined(); // the process has reconnected, and still receives events
        end.countDown();
        assertEquals(STATUS.SUCCESS, PilotUtil.waitUntilPilotExecutionFinished(run));
        controller.close();
    }

    @Test
    public void aCrashedProcessAbortsTheRun() throws Exception {
        System.setProperty("pilot.process.grace.ms", "300");
        try {
            ZooKeeperRegistry other = new ZooKeeperRegistry(connect, "other");
            Context run = PilotUtil.start(() -> {
                try {
                    other.register(PilotUtil.getPilotID(), "other-1");
                    other.close(); // simulates a crash: the thread was not deregistered
                } catch (Exception e) {
                    PilotUtil.error(e);
                }
            });
            assertEquals(STATUS.ABORTED, PilotUtil.waitUntilPilotExecutionFinished(run));
        } finally {
            System.clearProperty("pilot.process.grace.ms");
        }
    }

    @Test
    public void concurrentStartsLeaveOneRun() throws Exception {
        for (int i = 0; i < 20; i++) {
            CyclicBarrier together = new CyclicBarrier(2);
            Thread[] threads = new Thread[2];
            for (int j = 0; j < 2; j++) {
                threads[j] = new Thread(() -> {
                    try {
                        together.await();
                        registry.createRun(org.pilot.Policy.defaults());
                    } catch (Exception e) {
                        // superseded by the other one
                    }
                });
                threads[j].start();
            }
            for (Thread t : threads) {
                t.join();
            }
            List<String> running = registry.client().getChildren(ZooKeeperRegistry.RUNS, false);
            assertEquals(1, running.size());
            assertEquals(STATUS.RUNNING, registry.result(Integer.parseInt(running.get(0))).status);
            registry.finish(Integer.parseInt(running.get(0)), STATUS.ABORTED, "");
        }
    }

    @Test
    public void manyChangesAreNoThreads() throws Exception {
        create("/many");
        CountDownLatch slow = new CountDownLatch(1);
        pilot(() -> {
            ShadowZooKeeper.getChildren(zk, "/many", e -> {
                try {
                    slow.await();
                } catch (InterruptedException x) {
                    PilotUtil.error(x);
                }
            });
            List<Op> ops = new ArrayList<>();
            for (int i = 0; i < 300; i++) {
                ops.add(Op.create("/many/n" + i, null, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT));
            }
            ShadowZooKeeper.multi(zk, ops);
            assertTrue(registry.threads(PilotUtil.getPilotID()).size() < 5);
            Thread t = State.own(new Thread(slow::countDown));
            PilotUtil.startThread(t);
            t.join();
            assertEquals(300, ShadowZooKeeper.exists(zk, "/many", null).getNumChildren());
        });
    }

    @Test
    public void childrenAreReadAtomically() throws Exception {
        create("/swap");
        create("/swap/s-0");
        AtomicInteger wrong = new AtomicInteger();
        pilot(() -> {
            AtomicBoolean stop = new AtomicBoolean();
            Thread reader = State.own(new Thread(() -> {
                try {
                    while (!stop.get()) {
                        if (children("/swap").size() != 1) {
                            wrong.incrementAndGet();
                        }
                    }
                } catch (Exception e) {
                    PilotUtil.error(e);
                }
            }));
            PilotUtil.startThread(reader);
            for (int i = 0; i < 100; i++) {
                ShadowZooKeeper.multi(zk, Arrays.asList(Op.delete("/swap/s-" + i, -1),
                        Op.create("/swap/s-" + (i + 1), null, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT)));
            }
            stop.set(true);
            reader.join();
        });
        assertEquals(0, wrong.get());
    }

    @Test
    public void namesAndNodesLikeTheServer() throws Exception {
        create("/names");
        for (int i = 0; i < 3; i++) {
            zk.delete(create("/names/n-", "", CreateMode.PERSISTENT_SEQUENTIAL), -1);
        }
        pilot(() -> {
            assertEquals("/names/n-0000000003", create("/names/n-", "", CreateMode.PERSISTENT_SEQUENTIAL));
            create("/names/other");
            assertEquals("/names/n-0000000005", create("/names/n-", "", CreateMode.PERSISTENT_SEQUENTIAL));

            create("/names/mine");
            zk.create("/names/mine", null, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            zk.create("/names/mine/production", null, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            assertEquals("the node of the run hides that of production", Collections.emptyList(),
                    children("/names/mine"));
            Stat s = ShadowZooKeeper.exists(zk, "/names/mine", null);
            assertTrue(s.getCzxid() > 0 && s.getMzxid() > 0);
            ShadowZooKeeper.delete(zk, "/names/mine", -1);
            try {
                ShadowZooKeeper.getACL(zk, "/names/mine", new Stat());
                fail("the run has deleted the node");
            } catch (KeeperException.NoNodeException e) {
                // expected
            }
        });
    }
}
