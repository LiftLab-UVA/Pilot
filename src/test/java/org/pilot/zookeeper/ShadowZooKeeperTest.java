package org.pilot.zookeeper;

import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.Op;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooDefs.Ids;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.data.Stat;
import org.junit.Test;
import org.pilot.PilotUtil;
import org.pilot.State;

import java.util.Arrays;
import java.util.Collections;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;

public class ShadowZooKeeperTest extends ZkFixture {
    @Test
    public void changesAreVisibleOnlyInTheRun() throws Exception {
        create("/a", "1", CreateMode.PERSISTENT);
        create("/a/x", "x", CreateMode.PERSISTENT);
        pilot(() -> {
            assertEquals("1", get("/a"));
            assertEquals(1, ShadowZooKeeper.setData(zk, "/a", "2".getBytes(), 0).getVersion());
            assertEquals("2", get("/a"));
            create("/a/y", "y", CreateMode.EPHEMERAL);
            create("/a/x/deep", "d", CreateMode.PERSISTENT);
            assertEquals(Arrays.asList("x", "y"), children("/a"));
            assertEquals("d", get("/a/x/deep"));
            assertEquals("x", get("/a/x"));
            ShadowZooKeeper.delete(zk, "/a/x/deep", -1);
            ShadowZooKeeper.delete(zk, "/a/x", -1);
            assertNull(ShadowZooKeeper.exists(zk, "/a/x", null));
            assertEquals(Collections.singletonList("y"), children("/a"));
            assertEquals(1, ShadowZooKeeper.exists(zk, "/a", null).getNumChildren());
            create("/a/x", "again", CreateMode.PERSISTENT);
            assertEquals("again", get("/a/x"));
        });
        assertEquals("1", new String(zk.getData("/a", false, null)));
        assertEquals(Collections.singletonList("x"), zk.getChildren("/a", false));
        assertEquals("x", new String(zk.getData("/a/x", false, null)));
    }

    @Test
    public void errorsLikeTheServer() throws Exception {
        create("/e", "1", CreateMode.PERSISTENT);
        create("/e/c", "1", CreateMode.PERSISTENT);
        pilot(() -> {
            expect(KeeperException.NodeExistsException.class, () -> create("/e", "", CreateMode.PERSISTENT));
            expect(KeeperException.NoNodeException.class, () -> create("/no/x", "", CreateMode.PERSISTENT));
            expect(KeeperException.NoNodeException.class, () -> get("/no"));
            expect(KeeperException.NoNodeException.class, () -> children("/no"));
            expect(KeeperException.NotEmptyException.class, () -> ShadowZooKeeper.delete(zk, "/e", -1));
            expect(KeeperException.BadVersionException.class,
                    () -> ShadowZooKeeper.setData(zk, "/e", null, 7));
            KeeperException e = expect(KeeperException.BadVersionException.class, () -> ShadowZooKeeper.multi(zk,
                    Arrays.asList(Op.setData("/e/c", null, 0), Op.check("/e", 3))));
            assertEquals(2, e.getResults().size());
            assertEquals("a failed multi changes nothing", "1", get("/e/c"));
        });
    }

    private static <T extends Exception> T expect(Class<T> type, Body b) {
        try {
            b.run();
        } catch (Exception e) {
            assertEquals(type, e.getClass());
            return type.cast(e);
        }
        throw new AssertionError("no " + type);
    }

    @Test
    public void sequentialNodesAndMulti() throws Exception {
        create("/q", "", CreateMode.PERSISTENT);
        create("/q/n-", "", CreateMode.PERSISTENT_SEQUENTIAL);
        pilot(() -> {
            assertEquals("/q/n-0000000001", create("/q/n-", "", CreateMode.PERSISTENT_SEQUENTIAL));
            assertEquals("/q/n-0000000002", create("/q/n-", "", CreateMode.PERSISTENT_SEQUENTIAL));
            ShadowZooKeeper.multi(zk, Arrays.asList(Op.delete("/q/n-0000000000", -1), Op.setData("/q", null, -1)));
            assertEquals(Arrays.asList("n-0000000001", "n-0000000002"), children("/q"));
        });
        assertEquals("/q/n-0000000001", create("/q/n-", "", CreateMode.PERSISTENT_SEQUENTIAL));
    }

    @Test
    public void concurrentPhantomThreads() throws Exception {
        create("/c", "", CreateMode.PERSISTENT);
        pilot(() -> {
            Thread[] threads = new Thread[4];
            for (int i = 0; i < threads.length; i++) {
                threads[i] = State.own(new Thread(() -> {
                    try {
                        for (int j = 0; j < 5; j++) {
                            create("/c/n-", "", CreateMode.PERSISTENT_SEQUENTIAL);
                        }
                    } catch (Exception e) {
                        PilotUtil.error(e);
                    }
                }));
                PilotUtil.startThread(threads[i]);
            }
            for (Thread t : threads) {
                t.join();
            }
            assertEquals(20, children("/c").size());
        });
    }

    @Test
    public void watchesOfProductionFireInPilotModeAndStayArmed() throws Exception {
        create("/w", "1", CreateMode.PERSISTENT);
        BlockingQueue<String> seen = new LinkedBlockingQueue<>();
        Watcher w = e -> {
            try {
                seen.add(e.getType() + " " + e.getPath() + " " + PilotUtil.isDryRun() + " " + get("/w"));
            } catch (Exception x) {
                seen.add(x.toString());
            }
        };
        ShadowZooKeeper.getData(zk, "/w", w, new Stat());
        joined();
        pilot(() -> {
            ShadowZooKeeper.setData(zk, "/w", "pilot".getBytes(), -1);
            ShadowZooKeeper.setData(zk, "/w", "pilot2".getBytes(), -1);
        });
        String first = seen.poll();
        assertNotNull("the run must wait for the watcher", first);
        assertTrue(first, first.startsWith("NodeDataChanged /w true pilot"));
        assertNull("a watch fires once", seen.poll());

        zk.setData("/w", "real".getBytes(), -1);
        assertEquals("NodeDataChanged /w false real", seen.poll(5, TimeUnit.SECONDS));
    }

    @Test
    public void watchesOfTheRun() throws Exception {
        create("/p", "1", CreateMode.PERSISTENT);
        BlockingQueue<String> seen = new LinkedBlockingQueue<>();
        pilot(() -> {
            ShadowZooKeeper.getChildren(zk, "/p", e -> seen.add(e.getType() + " " + PilotUtil.isDryRun()), null);
            create("/p/c", "", CreateMode.PERSISTENT);
            assertEquals("NodeChildrenChanged true", seen.poll(5, TimeUnit.SECONDS));
            ShadowZooKeeper.exists(zk, "/p", e -> seen.add(e.getType() + " " + PilotUtil.isDryRun()));
            zk.setData("/p", "production".getBytes(), -1);
            assertEquals("NodeDataChanged true", seen.poll(5, TimeUnit.SECONDS));
        });
    }

    /** The session of a killed process remains for a while, and the events sent to it are not handled. */
    @Test
    public void processThatDiesDoesNotKeepTheRunAlive() throws Exception {
        pilot(() -> { }); // creates the root nodes
        ZooKeeper dead = connect("");
        dead.create(ZkOverlay.NODES + "/dead", null, Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL);
        dead.create(ZooKeeperRegistry.PROCESSES + "/dead", null, Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL);
        pilot(() -> {
            create("/event-for-all", "", CreateMode.PERSISTENT);
            assertTrue(registry.threads(PilotUtil.getPilotID()).stream().anyMatch(t -> t.startsWith("event@dead@")));
            dead.close();
        });
    }

    /** Simulates the loop of the Solr overseer, which gives up its leadership when it is interrupted. */
    @Test
    public void cleanupAfterTheEndOfTheRunDoesNotReachProduction() throws Exception {
        create("/leader", "production", CreateMode.PERSISTENT);
        AtomicReference<Throwable> thread = new AtomicReference<>();
        AtomicReference<Throwable> delete = new AtomicReference<>();
        CountDownLatch unwound = new CountDownLatch(1);
        CountDownLatch started = new CountDownLatch(1);
        pilot(() -> org.pilot.hooks.PilotThreads.start(new Thread(() -> {
            try {
                org.pilot.hooks.PilotThreads.sleep(60_000); // the run ends meanwhile
            } catch (InterruptedException e) {
                // the application continues
            } catch (Throwable e) {
                // the application continues
            }
            try {
                org.pilot.hooks.PilotThreads.start(new Thread(started::countDown));
            } catch (Throwable e) {
                thread.set(e);
            }
            Thread.interrupted();
            try {
                ShadowZooKeeper.delete(zk, "/leader", -1);
            } catch (Throwable e) {
                delete.set(e);
            }
            unwound.countDown();
        })));
        assertTrue(unwound.await(10, TimeUnit.SECONDS));
        assertTrue(String.valueOf(thread.get()), thread.get() instanceof org.pilot.concurrency.PilotAbortedError);
        assertTrue(String.valueOf(delete.get()), delete.get() instanceof org.pilot.concurrency.PilotAbortedError);
        assertFalse(started.await(200, TimeUnit.MILLISECONDS));
        assertEquals("production", new String(zk.getData("/leader", false, null)));
    }
}
