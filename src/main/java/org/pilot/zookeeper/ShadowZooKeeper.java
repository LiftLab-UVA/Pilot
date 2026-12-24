package org.pilot.zookeeper;

import io.opentelemetry.api.trace.Span;
import org.apache.zookeeper.AsyncCallback;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.KeeperException.Code;
import org.apache.zookeeper.Op;
import org.apache.zookeeper.OpResult;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.Watcher.Event.EventType;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.data.ACL;
import org.apache.zookeeper.data.Stat;
import org.pilot.PilotUtil;
import org.pilot.concurrency.ThreadManager;
import org.pilot.trace.Recording;
import org.pilot.zookeeper.ZkWatches.Watch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Replacements for the methods of the ZooKeeper client (paper appendix B.3, "asynchronous cross-
 * service communication").
 *
 * Production calls are passed on, and their watches are recorded. Pilot calls work on a copy-on-
 * write overlay that all nodes share, see ZkOverlay. When a pilot run changes a node, every process
 * delivers the event in pilot mode to the watchers that production and the run itself have
 * registered for the node, see ZkWatches. The watch of production stays armed.
 */
public final class ShadowZooKeeper {
    public static final String ROOT = "/pilot-zk";

    private static final Logger LOG = LoggerFactory.getLogger(ShadowZooKeeper.class);

    private static final ExecutorService SETUP = daemon("pilot-zk-setup");
    private static final AtomicBoolean JOINED = new AtomicBoolean();
    private static volatile ZkOverlay overlay;

    private ShadowZooKeeper() {
    }

    private static ExecutorService daemon(String name) {
        return Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, name);
            t.setDaemon(true);
            return t;
        });
    }

    private static boolean pilot() {
        if (PilotUtil.isDryRun()) {
            return true;
        }
        if (JOINED.compareAndSet(false, true)) {
            // Registers this process for events, so that events of runs on other machines reach its
            // watchers.
            SETUP.execute(() -> {
                try {
                    overlay();
                } catch (Throwable t) {
                    JOINED.set(false);
                    LOG.warn("This process does not take part in pilot runs yet", t);
                }
            });
        }
        return false;
    }

    private static ZkOverlay overlay() {
        ZkOverlay o = overlay;
        if (o == null) {
            synchronized (ShadowZooKeeper.class) {
                o = overlay;
                if (o == null) {
                    if (!(ThreadManager.registry() instanceof ZooKeeperRegistry)) {
                        throw new IllegalStateException("pilot runs on ZooKeeper need the ZooKeeper registry");
                    }
                    o = new ZkOverlay((ZooKeeperRegistry) ThreadManager.registry());
                    overlay = o;
                }
            }
        }
        return o;
    }

    private static ZkOverlay.Txn txn(ZooKeeper zk) {
        return overlay().begin(PilotUtil.getPilotID(), zk, chroot(zk));
    }

    // ---- reads that set watches ----

    private interface Read<T> {
        T run(Watcher w) throws KeeperException, InterruptedException;
    }

    private static <T> T watching(ZooKeeper zk, String path, Watcher w, int kind, Read<T> production,
                                  BiRead<T> overlay) throws KeeperException, InterruptedException {
        boolean pilot = pilot();
        if (w == null) {
            return pilot ? txn(zk).run(t -> overlay.run(t, null)) : production.run(null);
        }
        String key = key(zk, path);
        Watch watch = new Watch(zk, w, PilotUtil.getPilotID());
        boolean fresh = ZkWatches.arm(key, watch, kind);
        boolean ok = false;
        try {
            T result;
            if (pilot) {
                ZkOverlay.Txn txn = txn(zk);
                result = txn.run(t -> overlay.run(t, watch));
                ZkWatches.registered(key, watch, kind, txn.lastChange(path));
            } else {
                result = production.run(watch);
                ZkWatches.registered(key, watch, kind);
            }
            ok = true;
            return result;
        } finally {
            if (!ok && fresh) {
                ZkWatches.unarm(key, watch, kind);
            }
        }
    }

    private interface BiRead<T> {
        T run(ZkOverlay.Txn t, Watcher w) throws KeeperException, InterruptedException, java.io.IOException;
    }

    /** Records a change by production while a recovery is recorded, to link it to the events that it causes. */
    private static void changed(ZooKeeper zk, long start, EventType type, String path) {
        if (Recording.isActive()) {
            Recording.changed(ZkWatches.change(type, key(zk, path)), start);
            if (type != EventType.NodeDataChanged) {
                String parent = path.substring(0, Math.max(1, path.lastIndexOf('/')));
                Recording.changed(ZkWatches.change(EventType.NodeChildrenChanged, key(zk, parent)), start);
            }
        }
    }

    // ---- methods of ZooKeeper ----

    public static String create(ZooKeeper zk, String path, byte[] data, List<ACL> acl, CreateMode mode)
            throws KeeperException, InterruptedException {
        if (!pilot()) {
            long start = System.currentTimeMillis();
            String created = zk.create(path, data, acl, mode);
            changed(zk, start, EventType.NodeCreated, created);
            return created;
        }
        return txn(zk).run(t -> t.create(path, data, mode));
    }

    public static void delete(ZooKeeper zk, String path, int version) throws KeeperException, InterruptedException {
        if (!pilot()) {
            long start = System.currentTimeMillis();
            zk.delete(path, version);
            changed(zk, start, EventType.NodeDeleted, path);
            return;
        }
        txn(zk).run(t -> {
            t.delete(path, version);
            return null;
        });
    }

    public static Stat setData(ZooKeeper zk, String path, byte[] data, int version)
            throws KeeperException, InterruptedException {
        if (!pilot()) {
            long start = System.currentTimeMillis();
            Stat s = zk.setData(path, data, version);
            changed(zk, start, EventType.NodeDataChanged, path);
            return s;
        }
        return txn(zk).run(t -> t.setData(path, data, version));
    }

    public static Stat exists(ZooKeeper zk, String path, Watcher w) throws KeeperException, InterruptedException {
        return watching(zk, path, w, ZkWatches.DATA, x -> zk.exists(path, x), (t, x) -> t.exists(path, x));
    }

    public static Stat exists(ZooKeeper zk, String path, boolean w) throws KeeperException, InterruptedException {
        return pilot() ? exists(zk, path, null) : zk.exists(path, w);
    }

    public static byte[] getData(ZooKeeper zk, String path, Watcher w, Stat stat)
            throws KeeperException, InterruptedException {
        return watching(zk, path, w, ZkWatches.DATA, x -> zk.getData(path, x, stat),
                (t, x) -> t.getData(path, x, stat));
    }

    public static byte[] getData(ZooKeeper zk, String path, boolean w, Stat stat)
            throws KeeperException, InterruptedException {
        return pilot() ? getData(zk, path, null, stat) : zk.getData(path, w, stat);
    }

    public static List<String> getChildren(ZooKeeper zk, String path, Watcher w)
            throws KeeperException, InterruptedException {
        return getChildren(zk, path, w, null);
    }

    public static List<String> getChildren(ZooKeeper zk, String path, Watcher w, Stat stat)
            throws KeeperException, InterruptedException {
        return watching(zk, path, w, ZkWatches.CHILDREN, x -> zk.getChildren(path, x, stat),
                (t, x) -> t.getChildren(path, x, stat));
    }

    public static List<String> getChildren(ZooKeeper zk, String path, boolean w)
            throws KeeperException, InterruptedException {
        return pilot() ? getChildren(zk, path, null, null) : zk.getChildren(path, w);
    }

    public static List<String> getChildren(ZooKeeper zk, String path, boolean w, Stat stat)
            throws KeeperException, InterruptedException {
        return pilot() ? getChildren(zk, path, null, stat) : zk.getChildren(path, w, stat);
    }

    public static List<OpResult> multi(ZooKeeper zk, Iterable<Op> ops) throws KeeperException, InterruptedException {
        if (pilot()) {
            return txn(zk).run(t -> t.multi(ops));
        }
        long start = System.currentTimeMillis();
        List<OpResult> results = zk.multi(ops);
        if (Recording.isActive()) {
            int i = 0;
            for (Op op : ops) {
                OpResult r = results.get(i++);
                if (r instanceof OpResult.CreateResult) {
                    // In the result of multi(), the client does not remove the chroot from this path.
                    String created = ((OpResult.CreateResult) r).getPath();
                    changed(zk, start, EventType.NodeCreated,
                            created.substring(Math.max(0, created.lastIndexOf(op.getPath()))));
                } else if (r instanceof OpResult.DeleteResult) {
                    changed(zk, start, EventType.NodeDeleted, op.getPath());
                } else if (r instanceof OpResult.SetDataResult) {
                    changed(zk, start, EventType.NodeDataChanged, op.getPath());
                }
            }
        }
        return results;
    }

    public static Stat setACL(ZooKeeper zk, String path, List<ACL> acl, int version)
            throws KeeperException, InterruptedException {
        // The overlay has no access control, so a run only learns whether the node exists.
        if (!pilot()) {
            return zk.setACL(path, acl, version);
        }
        Stat s = exists(zk, path, null);
        if (s == null) {
            throw KeeperException.create(Code.NONODE, path);
        }
        return s;
    }

    public static List<ACL> getACL(ZooKeeper zk, String path, Stat stat) throws KeeperException, InterruptedException {
        if (!pilot()) {
            return zk.getACL(path, stat);
        }
        if (exists(zk, path, null) == null) {
            throw KeeperException.create(Code.NONODE, path);
        }
        return zk.exists(path, false) != null ? zk.getACL(path, stat)
                : org.apache.zookeeper.ZooDefs.Ids.OPEN_ACL_UNSAFE;
    }

    // Asynchronous calls run on a phantom thread, which also delivers the callback.

    private interface Call {
        void run() throws KeeperException, InterruptedException;
    }

    private static void async(Call call, java.util.function.IntConsumer callback) {
        PilotUtil.startThread(new Thread(() -> {
            int rc = Code.OK.intValue();
            try {
                call.run();
            } catch (KeeperException e) {
                rc = e.code().intValue();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                rc = Code.CONNECTIONLOSS.intValue();
            }
            callback.accept(rc);
        }, "pilot-zk-async"));
    }

    public static void create(ZooKeeper zk, String path, byte[] data, List<ACL> acl, CreateMode mode,
                              AsyncCallback.StringCallback cb, Object ctx) {
        if (!pilot()) {
            long start = System.currentTimeMillis();
            zk.create(path, data, acl, mode, !Recording.isActive() ? cb : (rc, p, c, name) -> {
                if (rc == Code.OK.intValue()) {
                    changed(zk, start, EventType.NodeCreated, name);
                }
                cb.processResult(rc, p, c, name);
            }, ctx);
            return;
        }
        String[] name = new String[1];
        async(() -> name[0] = create(zk, path, data, acl, mode), rc -> cb.processResult(rc, path, ctx, name[0]));
    }

    public static void delete(ZooKeeper zk, String path, int version, AsyncCallback.VoidCallback cb, Object ctx) {
        if (!pilot()) {
            changed(zk, System.currentTimeMillis(), EventType.NodeDeleted, path);
            zk.delete(path, version, cb, ctx);
            return;
        }
        async(() -> delete(zk, path, version), rc -> cb.processResult(rc, path, ctx));
    }

    public static void setData(ZooKeeper zk, String path, byte[] data, int version, AsyncCallback.StatCallback cb,
                               Object ctx) {
        if (!pilot()) {
            changed(zk, System.currentTimeMillis(), EventType.NodeDataChanged, path);
            zk.setData(path, data, version, cb, ctx);
            return;
        }
        Stat[] s = new Stat[1];
        async(() -> s[0] = setData(zk, path, data, version), rc -> cb.processResult(rc, path, ctx, s[0]));
    }

    public static void getData(ZooKeeper zk, String path, Watcher w, AsyncCallback.DataCallback cb, Object ctx) {
        if (!pilot()) {
            if (w == null) {
                zk.getData(path, null, cb, ctx);
                return;
            }
            String key = key(zk, path);
            Watch watch = new Watch(zk, w, 0);
            boolean fresh = ZkWatches.arm(key, watch, ZkWatches.DATA);
            zk.getData(path, watch, (AsyncCallback.DataCallback) (rc, p, c, data, stat) -> {
                if (rc == Code.OK.intValue()) {
                    ZkWatches.registered(key, watch, ZkWatches.DATA);
                } else if (fresh) {
                    ZkWatches.unarm(key, watch, ZkWatches.DATA);
                }
                cb.processResult(rc, p, c, data, stat);
            }, ctx);
            return;
        }
        Stat s = new Stat();
        byte[][] d = new byte[1][];
        async(() -> d[0] = getData(zk, path, w, s), rc -> cb.processResult(rc, path, ctx, d[0], s));
    }

    /** A run does not close the session of production. */
    public static void close(ZooKeeper zk) throws InterruptedException {
        if (!PilotUtil.isDryRun()) {
            ZkWatches.closed(zk);
            zk.close();
        }
    }

    // ---- chroot ----

    private static final Field CNXN = field(ZooKeeper.class, "cnxn");
    private static final Field CHROOT = field(CNXN.getType(), "chrootPath");

    private static Field field(Class<?> c, String name) {
        try {
            Field f = c.getDeclaredField(name);
            f.setAccessible(true);
            return f;
        } catch (NoSuchFieldException e) {
            throw new IllegalStateException("Unsupported ZooKeeper client version", e);
        }
    }

    static String key(ZooKeeper zk, String path) {
        return key(chroot(zk), path);
    }

    /** Full path in ZooKeeper. */
    static String key(String chroot, String path) {
        String k = chroot + path;
        return k.length() > 1 && k.endsWith("/") ? k.substring(0, k.length() - 1) : k;
    }

    static String chroot(ZooKeeper zk) {
        try {
            String c = (String) CHROOT.get(CNXN.get(zk));
            return c == null ? "" : c;
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }

    static String currentSpan() {
        return Span.current().getSpanContext().getSpanId();
    }
}
