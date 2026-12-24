package org.pilot.zookeeper;

import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.ZooDefs.Ids;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.server.NIOServerCnxnFactory;
import org.apache.zookeeper.server.ServerCnxn;
import org.apache.zookeeper.server.ZooKeeperServer;
import org.junit.BeforeClass;
import org.pilot.PilotUtil;
import org.pilot.STATUS;
import org.pilot.concurrency.ThreadManager;

import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;

/** A ZooKeeper server in this JVM, which all test classes share. */
public abstract class ZkFixture {
    static ZooKeeperServer server;
    static NIOServerCnxnFactory network;
    static String connect;
    static ZooKeeper zk;
    static ZooKeeperRegistry registry;

    @BeforeClass
    public static void startServer() throws Exception {
        if (server == null) {
            System.setProperty("zookeeper.admin.enableServer", "false");
            System.setProperty("pilot.trace.file", Files.createTempFile("pilot-trace", ".txt").toString());
            server = new ZooKeeperServer(Files.createTempDirectory("zk").toFile(),
                    Files.createTempDirectory("zk").toFile(), 2000);
            network = new NIOServerCnxnFactory();
            network.configure(new InetSocketAddress("127.0.0.1", 0), 100);
            network.startup(server);
            connect = "127.0.0.1:" + network.getLocalPort();
            zk = connect("");
            zk.create("/solr", null, Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            // Other test classes of this JVM have finished runs with small ids.
            zk.create(ZooKeeperRegistry.MAX_ID, "100000".getBytes(), Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            zk = connect("/solr"); // the target system uses a chroot
            registry = new ZooKeeperRegistry(connect);
        }
        System.setProperty("pilot.timeout.ms", "60000");
        ThreadManager.setRegistry(registry);
        joined();
    }

    static ZooKeeper connect(String chroot) throws Exception {
        CountDownLatch up = new CountDownLatch(1);
        ZooKeeper z = new ZooKeeper(connect + chroot, 30_000, e -> up.countDown());
        assertTrue(up.await(10, TimeUnit.SECONDS));
        return z;
    }

    /**
     * Waits until this process has joined the overlay, which happens in the background after its first
     * production call.
     */
    static void joined() throws Exception {
        ShadowZooKeeper.exists(zk, "/", null);
        for (int i = 0; i < 200; i++) {
            try {
                if (registry.client().exists(ZkOverlay.NODES + "/" + ThreadManager.processName(), false) != null) {
                    return;
                }
            } catch (KeeperException e) {
                // the client is being replaced
            }
            Thread.sleep(50);
        }
        fail("the process did not join");
    }

    /** Closes all connections. The clients reconnect after a short time. */
    static void disconnect() {
        network.closeAll(ServerCnxn.DisconnectReason.UNKNOWN);
    }

    interface Body {
        void run() throws Exception;
    }

    static STATUS run(Body b) {
        AtomicReference<Throwable> failure = new AtomicReference<>();
        STATUS s = PilotUtil.waitUntilPilotExecutionFinished(PilotUtil.start(() -> {
            try {
                b.run();
            } catch (Throwable t) {
                failure.set(t);
            }
        }));
        if (failure.get() != null) {
            throw new AssertionError(failure.get());
        }
        return s;
    }

    static void pilot(Body b) throws Exception {
        assertEquals(STATUS.SUCCESS, run(b));
        assertEquals("the overlay is removed", Collections.singletonList("nodes"),
                registry.client().getChildren(ShadowZooKeeper.ROOT, false));
    }

    static String create(String path, String data, CreateMode mode) throws Exception {
        return ShadowZooKeeper.create(zk, path, data.getBytes(), Ids.OPEN_ACL_UNSAFE, mode);
    }

    static String create(String path) throws Exception {
        return create(path, "", CreateMode.PERSISTENT);
    }

    static void set(String path, String data) throws Exception {
        ShadowZooKeeper.setData(zk, path, data.getBytes(), -1);
    }

    static String get(String path) throws Exception {
        return new String(ShadowZooKeeper.getData(zk, path, null, null));
    }

    static List<String> children(String path) throws Exception {
        List<String> c = ShadowZooKeeper.getChildren(zk, path, null, null);
        Collections.sort(c);
        return c;
    }
}
