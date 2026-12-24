package org.pilot.zookeeper;

import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.Watcher.Event.EventType;
import org.apache.zookeeper.ZooKeeper;
import org.junit.Test;
import org.pilot.PilotUtil;
import org.pilot.STATUS;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;

/** The order of events in a run, with concurrent changes by production. */
public class ZkWatchesTest extends ZkFixture {
    private static void production(Body b) throws Exception {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread t = new Thread(() -> {
            try {
                b.run();
            } catch (Throwable x) {
                failure.set(x);
            }
        });
        t.start();
        t.join();
        assertNull(failure.get());
    }

    /** A watcher that reads and registers again, like those of ZkStateReader. */
    @Test
    public void aWatcherOfTheRunSurvivesChangesOfBothSides() throws Exception {
        create("/both");
        BlockingQueue<String> seen = new LinkedBlockingQueue<>();
        pilot(() -> {
            Watcher w = new Watcher() {
                @Override
                public void process(WatchedEvent e) {
                    try {
                        seen.add(PilotUtil.isDryRun() + " "
                                + new String(ShadowZooKeeper.getData(zk, "/both", this, null)));
                    } catch (Exception x) {
                        seen.add(x.toString());
                    }
                }
            };
            ShadowZooKeeper.getData(zk, "/both", w, null);
            production(() -> zk.setData("/both", "production".getBytes(), -1));
            assertEquals("true production", seen.poll(5, TimeUnit.SECONDS));
            for (int i = 0; i < 3; i++) {
                set("/both", "pilot" + i);
                assertEquals("true pilot" + i, seen.poll(5, TimeUnit.SECONDS));
            }
        });
        assertNull(seen.poll());
    }

    @Test
    public void aWatchThatThePilotChangeHasUsedUpIsNotMissedInTheNextProductionChange() throws Exception {
        create("/used");
        create("/used/c");
        BlockingQueue<String> seen = new LinkedBlockingQueue<>();
        Watcher w = e -> seen.add(e.getType().toString());
        pilot(() -> {
            ShadowZooKeeper.getChildren(zk, "/used", w, null);
            create("/used/pilot"); // fires the watch for the run; it stays armed in the real client
            assertEquals("NodeChildrenChanged", seen.poll(5, TimeUnit.SECONDS));
            ShadowZooKeeper.getChildren(zk, "/used", w, null); // equal, so the client keeps the old wrapper
            production(() -> create("/used/production"));
            assertEquals("NodeChildrenChanged", seen.poll(5, TimeUnit.SECONDS));
            create("/used/pilot2");
            Thread.sleep(300);
            assertNull("a watch fires once", seen.poll());
        });
    }

    /** Like ZkDistributedQueue, which counts its watches and sets one if there is none. */
    private static final class Queue {
        final String dir;
        final Map<Integer, Integer> watches = new HashMap<>(); // per run, like shadow fields

        Queue(String dir) {
            this.dir = dir;
        }

        synchronized int count(int change) {
            return watches.merge(PilotUtil.getPilotID(), watches.getOrDefault(0, 0) * 0 + change, Integer::sum);
        }

        void inherit() {
            watches.put(PilotUtil.getPilotID(), watches.get(0));
        }

        private final class ChildWatcher implements Watcher {
            @Override
            public void process(WatchedEvent e) {
                if (e.getType() != EventType.None) {
                    count(-1);
                }
            }
        }

        void consume() throws Exception {
            for (int round = 0; round < 5; round++) {
                Watcher w = count(0) == 0 ? new ChildWatcher() : null;
                List<String> names = ShadowZooKeeper.getChildren(zk, dir, w, null);
                if (w != null) {
                    count(1);
                }
                for (String n : names) {
                    ShadowZooKeeper.delete(zk, dir + "/" + n, -1);
                }
                Thread.sleep(50);
            }
        }
    }

    @Test
    public void watchesThatProductionRegistersAgainDoNotConcernTheRun() throws Exception {
        create("/queue");
        Queue q = new Queue("/queue");
        q.consume();
        assertEquals(1, q.count(0));
        pilot(() -> {
            q.inherit();
            create("/queue/qn-", "RECOVERING", CreateMode.PERSISTENT_SEQUENTIAL);
            Thread.sleep(200);
            production(() -> {
                create("/queue/qn-", "production", CreateMode.PERSISTENT_SEQUENTIAL);
                q.consume();
                assertEquals(1, q.count(0));
            });
            q.consume();
            assertEquals("one watch of the run is armed", 1, q.count(0));
            create("/queue/qn-", "ACTIVE", CreateMode.PERSISTENT_SEQUENTIAL);
            Thread.sleep(200);
            assertEquals("and has seen the last message", 0, q.count(0));
        });
    }

    /** OverseerTaskQueue.offer creates a node for the answer and waits for a change of it. */
    @Test
    public void aWatchDoesNotFireForWhatItsReadHasSeen() throws Exception {
        create("/answers");
        pilot(() -> {
            for (int i = 0; i < 5; i++) {
                String id = create("/answers/qnr-", "", CreateMode.PERSISTENT_SEQUENTIAL);
                BlockingQueue<String> seen = new LinkedBlockingQueue<>();
                ShadowZooKeeper.exists(zk, id, e -> seen.add(e.getType().toString()));
                assertNull(seen.poll(100, TimeUnit.MILLISECONDS));
                set(id, "answer");
                assertEquals("NodeDataChanged", seen.poll(5, TimeUnit.SECONDS));
            }
        });
    }

    /** SolrZkClient runs watchers on another thread, so there is a gap after each event. */
    @Test
    public void aChangeBetweenEventAndRegistrationOfProductionIsDeliveredLater() throws Exception {
        create("/gap");
        BlockingQueue<String> seen = new LinkedBlockingQueue<>();
        CountDownLatch fired = new CountDownLatch(1);
        CountDownLatch goOn = new CountDownLatch(1);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        Watcher w = new Watcher() {
            @Override
            public void process(WatchedEvent e) {
                if (PilotUtil.isDryRun()) {
                    seen.add("pilot");
                    return;
                }
                executor.submit(() -> {
                    fired.countDown();
                    goOn.await();
                    return ShadowZooKeeper.getData(zk, "/gap", this, null);
                });
            }
        };
        ShadowZooKeeper.getData(zk, "/gap", w, null);
        pilot(() -> {
            ShadowZooKeeper.exists(zk, "/gap", e -> { }); // this process has joined the run
            production(() -> zk.setData("/gap", "production".getBytes(), -1));
            fired.await();
            set("/gap", "pilot");
            new Thread(() -> {
                try {
                    Thread.sleep(300); // the run is idle in the meantime
                } catch (InterruptedException e) {
                    // continue
                }
                goOn.countDown();
            }).start();
        });
        assertEquals("pilot", seen.poll());
        assertNull(seen.poll());
        executor.shutdown();
    }

    @Test
    public void productionSeesNoDifference() throws Exception {
        create("/plain");
        create("/hooked");
        AtomicInteger plain = new AtomicInteger();
        AtomicInteger hooked = new AtomicInteger();
        Watcher p = e -> plain.incrementAndGet();
        Watcher h = e -> hooked.incrementAndGet();
        zk.getChildren("/plain", p);
        zk.getData("/plain", p, null);
        ShadowZooKeeper.getChildren(zk, "/hooked", h);
        ShadowZooKeeper.getData(zk, "/hooked", h, null);
        zk.delete("/plain", -1);
        zk.delete("/hooked", -1);
        Thread.sleep(300);
        assertEquals(1, plain.get());
        assertEquals("a client calls a watcher once when a node is deleted", 1, hooked.get());
    }

    @Test
    public void nothingIsKeptForOldWatches() throws Exception {
        java.lang.reflect.Field f = ZkWatches.class.getDeclaredField("WATCHES");
        f.setAccessible(true);
        Map<?, ?> watches = (Map<?, ?>) f.get(null);
        for (int i = 0; i < 20; i++) {
            String path = create("/old-", "", CreateMode.PERSISTENT_SEQUENTIAL);
            ShadowZooKeeper.exists(zk, path, e -> { });
            ShadowZooKeeper.delete(zk, path, -1);
        }
        Thread.sleep(300);
        for (Object key : new ArrayList<>(watches.keySet())) {
            assertFalse(key.toString(), key.toString().contains("/old-"));
        }
    }

    @Test
    public void childrenOfTheRootOfAChroot() throws Exception {
        BlockingQueue<String> seen = new LinkedBlockingQueue<>();
        ShadowZooKeeper.getChildren(zk, "/", e -> seen.add(e.getPath() + " " + PilotUtil.isDryRun()));
        pilot(() -> create("/below-root"));
        assertEquals("/ true", seen.poll());
    }

    @Test
    public void aRunEndsIfProductionClosesItsClient() throws Exception {
        create("/closed");
        ZooKeeper other = connect("/solr");
        assertEquals(STATUS.ABORTED, run(() -> {
            ShadowZooKeeper.getData(other, "/closed", e -> { }, null);
            try {
                production(() -> ShadowZooKeeper.close(other));
                Thread.sleep(5_000);
                fail("not interrupted");
            } catch (InterruptedException e) {
                // the run is being stopped
            }
        }));
    }

    @Test
    public void eventsOfAnEndedRunAreDropped() throws Exception {
        create("/slow");
        create("/late");
        CountDownLatch in = new CountDownLatch(1);
        CountDownLatch out = new CountDownLatch(1);
        List<String> late = Collections.synchronizedList(new ArrayList<>());
        ShadowZooKeeper.getData(zk, "/slow", e -> {
            in.countDown();
            while (out.getCount() > 0) {
                Thread.interrupted();
                Thread.yield();
            }
        }, null);
        ShadowZooKeeper.getData(zk, "/late", e -> late.add("called"), null);
        io.opentelemetry.context.Context run = PilotUtil.start(() -> {
            try {
                set("/slow", "x");
                set("/late", "x");
            } catch (Exception e) {
                PilotUtil.error(e);
            }
        });
        in.await();
        Thread.sleep(200);
        PilotUtil.abort(run, "operator");
        Thread.sleep(300);
        out.countDown();
        Thread.sleep(300);
        assertEquals(Collections.emptyList(), late);
    }
}
