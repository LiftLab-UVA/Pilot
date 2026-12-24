package org.pilot.zookeeper;

import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.KeeperException.Code;
import org.apache.zookeeper.Op;
import org.apache.zookeeper.OpResult;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.Watcher.Event.EventType;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.data.Stat;
import org.pilot.concurrency.PilotAbortedError;
import org.pilot.concurrency.PilotRuns;
import org.pilot.concurrency.RunRecorder;
import org.pilot.concurrency.ThreadManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Copy-on-write view of ZooKeeper for pilot runs, stored in ZooKeeper itself so that all nodes of
 * a run see the same state.
 *
 * <pre>
 * /pilot-zk/nodes/PROCESS      processes that receive events; not ephemeral, so that no event is lost
 *                              while a process with an expired session reconnects
 * /pilot-zk/ID/t/PATH          state of node PATH in the run, or a marker, see Kind
 * /pilot-zk/ID/e/PROCESS/e-N   changes that PROCESS has yet to deliver to its watchers
 * /pilot-zk/ID/c/COMMIT        exists for a short time after a commit, see Txn.commit
 * </pre>
 */
final class ZkOverlay {
    private static final Logger LOG = LoggerFactory.getLogger(ZkOverlay.class);
    static final String NODES = ShadowZooKeeper.ROOT + "/nodes";
    private static final int RETRIES = 200;
    private static final int FOLLOW_RETRY_MILLIS = 500;

    /** What a node of the overlay says about the production node of the same path. */
    private enum Kind {
        /** Nothing about the node itself; it records changes of the children, or has nodes below it. */
        THROUGH,
        /** Data and versions come from the overlay; children are merged. */
        DATA,
        /** The run created this node: whatever production has or creates there is hidden. */
        OPAQUE,
        DELETED
    }

    /** A change that a process delivers to its watchers. */
    static final class Change {
        final EventType type;
        final String path;
        final String spanId;
        final long zxid;

        Change(EventType type, String path, String spanId, long zxid) {
            this.type = type;
            this.path = path;
            this.spanId = spanId;
            this.zxid = zxid;
        }
    }

    private final ZooKeeperRegistry registry;
    private final String process = ThreadManager.processName();
    private final AtomicLong commits = new AtomicLong();

    ZkOverlay(ZooKeeperRegistry registry) {
        this.registry = registry;
        try {
            registry.createIfAbsent(ShadowZooKeeper.ROOT, "");
            registry.createIfAbsent(NODES, "");
            follow();
        } catch (KeeperException | IOException e) {
            throw new IllegalStateException("Cannot set up the ZooKeeper overlay", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        }
    }

    // ---- event delivery ----

    /** The last event that was read, by run. Only used by follow(). */
    private final Map<Integer, String> read = new HashMap<>();
    /** A single object, so that the client registers it only once per path. */
    private final Watcher changed = e -> followSoon(0);
    private final ScheduledExecutorService follower = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "pilot-zk-follow");
        t.setDaemon(true);
        return t;
    });

    private void followSoon(long delay) {
        follower.schedule(() -> {
            try {
                follow();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            } catch (KeeperException | IOException | RuntimeException e) {
                LOG.warn("Cannot follow the pilot runs in ZooKeeper; trying again", e);
                followSoon(FOLLOW_RETRY_MILLIS);
            }
        }, delay, TimeUnit.MILLISECONDS);
    }

    /**
     * Registers this process, and reads all pending events. Every call checks everything and sets every
     * watch again, so that events are not lost when the connection is interrupted.
     */
    private synchronized void follow() throws KeeperException, InterruptedException, IOException {
        registry.createIfAbsent(NODES + "/" + process, "");
        Set<Integer> running = new HashSet<>();
        for (String name : registry.call(z -> z.getChildren(ShadowZooKeeper.ROOT, changed))) {
            if (!name.equals("nodes")) {
                running.add(Integer.parseInt(name));
            }
        }
        read.keySet().retainAll(running);
        for (int run : running) {
            try {
                readEvents(run);
            } catch (KeeperException.NoNodeException e) {
                // This process has joined after the start of the run, or the run is over.
            }
        }
    }

    private void readEvents(int run) throws KeeperException, InterruptedException, IOException {
        String inbox = inbox(run, process);
        List<String> names = registry.call(z -> z.getChildren(inbox, changed));
        Collections.sort(names);
        for (String name : names) {
            if (name.compareTo(read.getOrDefault(run, "")) <= 0) {
                continue;
            }
            Stat s = new Stat();
            byte[] b = registry.call(z -> z.getData(inbox + "/" + name, false, s));
            read.put(run, name);
            decodeEvents(run, b, s.getCzxid());
            registry.client().delete(inbox + "/" + name, -1, (rc, p, c) -> { }, null);
        }
    }

    private static String inbox(int run, String process) {
        return ShadowZooKeeper.ROOT + "/" + run + "/e/" + process;
    }

    /**
     * Creates the nodes of a run. The inboxes are created before the first change, so that no event is
     * lost.
     */
    private void ensureRun(int run) throws KeeperException, InterruptedException, IOException {
        String root = ShadowZooKeeper.ROOT + "/" + run;
        if (registry.call(z -> z.exists(root + "/t", false)) != null) {
            return;
        }
        if (!registry.isRunning(run)) {
            throw new PilotAbortedError("pilot run " + run + " is over");
        }
        List<Op> ops = new ArrayList<>();
        ops.add(create(root, new byte[0]));
        ops.add(create(root + "/c", new byte[0]));
        ops.add(create(root + "/e", new byte[0]));
        List<String> processes = registry.call(z -> z.getChildren(NODES, false));
        for (String p : registry.gone(processes)) {
            processes.remove(p);
            registry.client().delete(NODES + "/" + p, -1, (rc, path, c) -> { }, null);
        }
        for (String p : processes) {
            ops.add(create(inbox(run, p), new byte[0]));
        }
        ops.add(create(root + "/t", new Node(Kind.THROUGH).encode()));
        try {
            registry.call(z -> z.multi(ops));
        } catch (KeeperException.NodeExistsException e) {
            // another phantom thread has created the nodes; multi is atomic, so they are complete
        }
    }

    private static Op create(String path, byte[] data) {
        return Op.create(path, data, ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
    }

    // ---- nodes ----

    private static final class Node {
        Kind kind;
        byte[] data;
        int version;
        int cversion;       // added to those of the production node
        int creations;      // children ever created, which is the next suffix for sequential ones
        long ephemeralOwner;
        long ctime;
        long mtime;
        /** Children that the run has created (true) or deleted. */
        final TreeMap<String, Boolean> children = new TreeMap<>();

        int stored = -1;    // version of the overlay node, -1 if there is none
        long czxid;
        long mzxid;
        boolean dirty;

        Node(Kind kind) {
            this.kind = kind;
        }

        byte[] encode() {
            try {
                ByteArrayOutputStream bytes = new ByteArrayOutputStream();
                DataOutputStream out = new DataOutputStream(bytes);
                out.writeByte(kind.ordinal());
                out.writeInt(version);
                out.writeInt(cversion);
                out.writeInt(creations);
                out.writeLong(ephemeralOwner);
                out.writeLong(ctime);
                out.writeLong(mtime);
                out.writeInt(data == null ? -1 : data.length);
                if (data != null) {
                    out.write(data);
                }
                out.writeInt(children.size());
                for (Map.Entry<String, Boolean> c : children.entrySet()) {
                    out.writeUTF(c.getKey());
                    out.writeBoolean(c.getValue());
                }
                return bytes.toByteArray();
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        }

        static Node decode(byte[] b, Stat s) {
            try {
                DataInputStream in = new DataInputStream(new ByteArrayInputStream(b));
                Node n = new Node(Kind.values()[in.readByte()]);
                n.version = in.readInt();
                n.cversion = in.readInt();
                n.creations = in.readInt();
                n.ephemeralOwner = in.readLong();
                n.ctime = in.readLong();
                n.mtime = in.readLong();
                int length = in.readInt();
                if (length >= 0) {
                    n.data = new byte[length];
                    in.readFully(n.data);
                }
                for (int i = in.readInt(); i > 0; i--) {
                    n.children.put(in.readUTF(), in.readBoolean());
                }
                n.stored = s.getVersion();
                n.czxid = s.getCzxid();
                n.mzxid = s.getMzxid();
                return n;
            } catch (IOException e) {
                throw new IllegalStateException("corrupt overlay node", e);
            }
        }
    }

    /** The changes of one commit, for one process. */
    private static byte[] encodeEvents(Set<List<String>> events, String span, String ticket) {
        StringBuilder text = new StringBuilder(span).append('\n').append(ticket);
        events.forEach(e -> text.append('\n').append(e.get(0)).append(' ').append(e.get(1)));
        return text.toString().getBytes(StandardCharsets.UTF_8);
    }

    private static void decodeEvents(int run, byte[] b, long zxid) {
        String[] lines = new String(b, StandardCharsets.UTF_8).split("\n");
        List<Change> changes = new ArrayList<>();
        for (int i = 2; i < lines.length; i++) {
            int space = lines[i].indexOf(' ');
            changes.add(new Change(EventType.valueOf(lines[i].substring(0, space)), lines[i].substring(space + 1),
                    lines[0], zxid));
        }
        ZkWatches.deliver(run, lines[0], lines[1], changes);
    }

    // ---- transactions ----

    interface Body<T> {
        T run(Txn t) throws KeeperException, InterruptedException, IOException;
    }

    Txn begin(int run, ZooKeeper production, String chroot) {
        return new Txn(run, production, chroot);
    }

    /**
     * One atomic operation of a run. Reads collect overlay nodes; run() writes the changed ones in
     * a single multi, conditional on their versions, and starts over if another node was faster.
     */
    final class Txn {
        private final int run;
        private final ZooKeeper production;
        private final String chroot;
        private final Map<String, Node> nodes = new HashMap<>();
        private final Set<List<String>> events = new LinkedHashSet<>();

        Txn(int run, ZooKeeper production, String chroot) {
            this.run = run;
            this.production = production;
            this.chroot = chroot;
        }

        <T> T run(Body<T> body) throws KeeperException, InterruptedException {
            try {
                PilotRuns.checkAborted();
                ensureRun(run);
                // Makes sure that later reads of this session, also on other servers, see everything that is
                // committed now.
                registry.client().sync(ShadowZooKeeper.ROOT, (rc, p, c) -> { }, null);
                for (int i = 0; i < RETRIES; i++) {
                    nodes.clear();
                    events.clear();
                    T result;
                    try {
                        result = body.run(this);
                    } catch (KeeperException e) {
                        if (unchanged()) {
                            throw e;
                        }
                        continue; // the error may be caused by reads before and after another commit
                    }
                    if (commit()) {
                        return result;
                    }
                }
                throw new IllegalStateException("too much contention in the ZooKeeper overlay");
            } catch (InterruptedException e) {
                PilotRuns.checkAborted(); // reports the end of the run as the reason
                throw e;
            } catch (IOException e) {
                throw new PilotAbortedError("no connection to the ZooKeeper overlay: " + e);
            }
        }

        /** Whether the data that this transaction has read is still current. */
        private boolean unchanged() throws KeeperException, InterruptedException, IOException {
            for (Map.Entry<String, Node> e : nodes.entrySet()) {
                Stat s = registry.call(z -> z.exists(at(e.getKey()), false));
                if ((s == null ? -1 : s.getVersion()) != e.getValue().stored) {
                    return false;
                }
            }
            return true;
        }

        private String key(String path) {
            return ShadowZooKeeper.key(chroot, path);
        }

        /** The last change to a node, or to its children, that run() has seen. */
        long lastChange(String path) {
            Node n = nodes.get(key(path));
            return n == null ? 0 : n.mzxid;
        }

        private String at(String key) {
            String root = ShadowZooKeeper.ROOT + "/" + run + "/t";
            return key.equals("/") ? root : root + key;
        }

        private String parent(String path) {
            int slash = path.lastIndexOf('/');
            return slash <= 0 ? "/" : path.substring(0, slash);
        }

        /** Overlay node; kind THROUGH if there is none. */
        private Node node(String path) throws KeeperException, InterruptedException, IOException {
            String key = key(path);
            Node n = nodes.get(key);
            if (n == null) {
                try {
                    Stat s = new Stat();
                    n = Node.decode(registry.call(z -> z.getData(at(key), false, s)), s);
                } catch (KeeperException.NoNodeException e) {
                    n = new Node(Kind.THROUGH);
                }
                nodes.put(key, n);
            }
            return n;
        }

        /** Whether an ancestor or the node itself is hidden from the run in production. */
        private boolean hidden(String path) throws KeeperException, InterruptedException, IOException {
            for (String p = path; !p.equals("/"); p = parent(p)) {
                Node n = node(p);
                if (n.kind == Kind.DELETED || n.kind == Kind.OPAQUE) {
                    return true;
                }
            }
            return false;
        }

        private Stat productionStat(String path, Watcher w) throws KeeperException, InterruptedException {
            return production.exists(path, w);
        }

        /** For checks: the number of children is that of production. */
        private Stat stat(String path) throws KeeperException, InterruptedException, IOException {
            return merged(path, null);
        }

        private Stat merged(String path, Watcher w) throws KeeperException, InterruptedException, IOException {
            Node n = node(path);
            // Changes by production to a node with data of the run are not visible to the run.
            Stat p = hidden(path) ? null : productionStat(path, n.kind == Kind.THROUGH ? w : null);
            if (n.kind == Kind.DELETED || n.kind == Kind.THROUGH && p == null) {
                return null;
            }
            Stat s = new Stat();
            if (p != null) {
                copy(p, s);
            }
            s.setCversion(s.getCversion() + n.cversion);
            if (n.kind != Kind.THROUGH) {
                s.setVersion(n.version);
                s.setMtime(n.mtime);
                s.setCtime(n.ctime);
                s.setEphemeralOwner(n.ephemeralOwner);
                s.setDataLength(n.data == null ? 0 : n.data.length);
                s.setMzxid(n.mzxid);
                if (p == null) {
                    s.setCzxid(n.czxid);
                    s.setPzxid(n.mzxid);
                }
            }
            return s;
        }

        Stat exists(String path, Watcher w) throws KeeperException, InterruptedException, IOException {
            Stat s = merged(path, w);
            if (s != null && !node(path).children.isEmpty()) {
                s.setNumChildren(children(path).size());
            }
            return s;
        }

        private void copy(Stat from, Stat to) {
            to.setCzxid(from.getCzxid());
            to.setMzxid(from.getMzxid());
            to.setCtime(from.getCtime());
            to.setMtime(from.getMtime());
            to.setVersion(from.getVersion());
            to.setCversion(from.getCversion());
            to.setAversion(from.getAversion());
            to.setEphemeralOwner(from.getEphemeralOwner());
            to.setDataLength(from.getDataLength());
            to.setNumChildren(from.getNumChildren());
            to.setPzxid(from.getPzxid());
        }

        private Stat require(String path) throws KeeperException, InterruptedException, IOException {
            Stat s = stat(path);
            if (s == null) {
                throw KeeperException.create(Code.NONODE, path);
            }
            return s;
        }

        byte[] getData(String path, Watcher w, Stat out) throws KeeperException, InterruptedException, IOException {
            Stat s = exists(path, w);
            if (s == null) {
                throw KeeperException.create(Code.NONODE, path);
            }
            if (out != null) {
                copy(s, out);
            }
            Node n = node(path);
            if (n.kind != Kind.THROUGH) {
                return n.data;
            }
            Stat p = new Stat();
            byte[] d = production.getData(path, false, p);
            if (out != null) {
                out.setVersion(p.getVersion());
            }
            return d;
        }

        List<String> getChildren(String path, Watcher w, Stat out)
                throws KeeperException, InterruptedException, IOException {
            Stat s = exists(path, null);
            if (s == null) {
                throw KeeperException.create(Code.NONODE, path);
            }
            if (out != null) {
                copy(s, out);
            }
            if (w != null && !hidden(path) && productionStat(path, null) != null) {
                production.getChildren(path, w);
            }
            return children(path);
        }

        private List<String> children(String path) throws KeeperException, InterruptedException, IOException {
            TreeSet<String> names = new TreeSet<>();
            if (!hidden(path)) {
                try {
                    names.addAll(production.getChildren(path, false));
                } catch (KeeperException.NoNodeException e) {
                    // exists only in the overlay
                }
                if (path.equals("/") && chroot.isEmpty()) {
                    names.removeIf(this::isRuntimeNode);
                }
            }
            node(path).children.forEach((c, created) -> {
                if (created) {
                    names.add(c);
                } else {
                    names.remove(c);
                }
            });
            return new ArrayList<>(names);
        }

        private boolean isRuntimeNode(String name) {
            return ("/" + name).equals(ShadowZooKeeper.ROOT) || ("/" + name).equals(ZooKeeperRegistry.PROCESSES)
                    || ("/" + name).equals(ZooKeeperRegistry.RUNS)
                    || ("/" + name).equals(ZooKeeperRegistry.MAX_ID)
                    || ("/" + name).equals(ZooKeeperRegistry.RESULTS)
                    || ("/" + name).equals(ZooKeeperRegistry.RECORDING);
        }

        String create(String path, byte[] data, CreateMode mode)
                throws KeeperException, InterruptedException, IOException {
            String parent = parent(path);
            Stat ps = stat(parent);
            if (ps == null) {
                throw KeeperException.create(Code.NONODE, path);
            }
            if (ps.getEphemeralOwner() != 0) {
                throw KeeperException.create(Code.NOCHILDRENFOREPHEMERALS, path);
            }
            Node pn = node(parent);
            // The server uses the number of created children. The cversion of a Stat also counts deletions.
            // The result is never below the counter of production, which continues during the run.
            Stat production = hidden(parent) ? null : productionStat(parent, null);
            if (production != null) {
                pn.creations = Math.max(pn.creations, (production.getCversion() + production.getNumChildren()) / 2);
            }
            if (mode.isSequential()) {
                path += String.format(java.util.Locale.ENGLISH, "%010d", pn.creations);
            }
            if (stat(path) != null) {
                throw KeeperException.create(Code.NODEEXISTS, path);
            }
            Node n = node(path);
            n.kind = Kind.OPAQUE;
            n.data = data;
            n.version = 0;
            n.cversion = 0;
            n.creations = 0;
            n.children.clear();
            n.ephemeralOwner = mode.isEphemeral() ? this.production.getSessionId() : 0;
            n.ctime = n.mtime = System.currentTimeMillis();
            n.dirty = true;
            pn.creations++;
            childChanged(pn, path, true);
            event(EventType.NodeCreated, path);
            event(EventType.NodeChildrenChanged, parent);
            return path;
        }

        void delete(String path, int version) throws KeeperException, InterruptedException, IOException {
            Stat s = require(path);
            checkVersion(path, version, s);
            if (!children(path).isEmpty()) {
                throw KeeperException.create(Code.NOTEMPTY, path);
            }
            Node n = node(path);
            n.kind = Kind.DELETED;
            n.data = null;
            n.ephemeralOwner = 0;
            n.dirty = true;
            String parent = parent(path);
            childChanged(node(parent), path, false);
            event(EventType.NodeDeleted, path);
            event(EventType.NodeChildrenChanged, parent);
        }

        private void childChanged(Node parent, String path, boolean created) {
            parent.children.put(path.substring(path.lastIndexOf('/') + 1), created);
            parent.cversion++;
            parent.dirty = true;
        }

        private void checkVersion(String path, int version, Stat s) throws KeeperException {
            if (version != -1 && version != s.getVersion()) {
                throw KeeperException.create(Code.BADVERSION, path);
            }
        }

        Stat setData(String path, byte[] data, int version)
                throws KeeperException, InterruptedException, IOException {
            Stat s = require(path);
            checkVersion(path, version, s);
            Node n = node(path);
            if (n.kind == Kind.THROUGH) {
                n.kind = Kind.DATA;
                n.ctime = s.getCtime();
                n.ephemeralOwner = s.getEphemeralOwner();
            }
            n.version = s.getVersion() + 1;
            n.data = data;
            n.mtime = System.currentTimeMillis();
            n.dirty = true;
            event(EventType.NodeDataChanged, path);
            return exists(path, null);
        }

        List<OpResult> multi(Iterable<Op> ops) throws KeeperException, InterruptedException, IOException {
            List<OpResult> results = new ArrayList<>();
            int i = 0;
            for (Op op : ops) {
                try {
                    results.add(apply(op));
                } catch (KeeperException e) {
                    throw multiFailure(e, i, ops);
                }
                i++;
            }
            return results;
        }

        private KeeperException multiFailure(KeeperException e, int failed, Iterable<Op> ops) {
            List<OpResult> results = new ArrayList<>();
            int i = 0;
            for (Op ignored : ops) {
                int code = i < failed ? Code.OK.intValue()
                        : i == failed ? e.code().intValue() : Code.RUNTIMEINCONSISTENCY.intValue();
                results.add(new OpResult.ErrorResult(code));
                i++;
            }
            KeeperException multi = KeeperException.create(e.code(), e.getPath());
            try {
                java.lang.reflect.Field f = KeeperException.class.getDeclaredField("results");
                f.setAccessible(true);
                f.set(multi, results);
            } catch (ReflectiveOperationException x) {
                LOG.debug("The results of a failed multi are lost", x);
            }
            return multi;
        }

        private OpResult apply(Op op) throws KeeperException, InterruptedException, IOException {
            String path = op.getPath();
            org.apache.jute.Record r = op.toRequestRecord();
            switch (op.getType()) {
                case ZooDefs.OpCode.create:
                case ZooDefs.OpCode.create2:
                case ZooDefs.OpCode.createContainer: {
                    org.apache.zookeeper.proto.CreateRequest c = (org.apache.zookeeper.proto.CreateRequest) r;
                    return new OpResult.CreateResult(create(path, c.getData(), CreateMode.fromFlag(c.getFlags())));
                }
                case ZooDefs.OpCode.delete:
                    delete(path, ((org.apache.zookeeper.proto.DeleteRequest) r).getVersion());
                    return new OpResult.DeleteResult();
                case ZooDefs.OpCode.setData: {
                    org.apache.zookeeper.proto.SetDataRequest d = (org.apache.zookeeper.proto.SetDataRequest) r;
                    return new OpResult.SetDataResult(setData(path, d.getData(), d.getVersion()));
                }
                case ZooDefs.OpCode.check:
                    checkVersion(path, ((org.apache.zookeeper.proto.CheckVersionRequest) r).getVersion(),
                            require(path));
                    node(path).dirty |= node(path).stored >= 0; // must not change before the commit
                    return new OpResult.CheckResult();
                default:
                    throw new UnsupportedOperationException("operation " + op.getType() + " in a pilot run");
            }
        }

        private void event(EventType type, String path) {
            events.add(Arrays.asList(type.name(), key(path)));
        }

        /** @return false if another thread or node changed one of the nodes since they were read */
        private boolean commit() throws KeeperException, InterruptedException, IOException {
            TreeMap<String, Op> creates = new TreeMap<>(); // parents sort before their children
            List<Op> ops = new ArrayList<>();
            for (Map.Entry<String, Node> e : new ArrayList<>(nodes.entrySet())) {
                Node n = e.getValue();
                if (!n.dirty) {
                    continue;
                }
                if (n.stored >= 0) {
                    ops.add(Op.setData(at(e.getKey()), n.encode(), n.stored));
                    continue;
                }
                creates.put(at(e.getKey()), ZkOverlay.create(at(e.getKey()), n.encode()));
                for (String k = parent(e.getKey()); !k.equals("/"); k = parent(k)) {
                    Node p = nodes.get(k);
                    if (p != null && (p.stored >= 0 || p.dirty) || creates.containsKey(at(k))) {
                        if (p != null && p.stored >= 0) {
                            break;
                        }
                        continue;
                    }
                    String ancestor = at(k);
                    if (registry.call(z -> z.exists(ancestor, false)) != null) {
                        break;
                    }
                    creates.put(ancestor, ZkOverlay.create(ancestor, new Node(Kind.THROUGH).encode()));
                }
            }
            if (ops.isEmpty() && creates.isEmpty()) {
                return true;
            }
            List<Op> all = new ArrayList<>(creates.values());
            all.addAll(ops);
            String root = ShadowZooKeeper.ROOT + "/" + run;
            String unique = process + "-" + commits.incrementAndGet();
            String marker = root + "/c/" + unique;
            all.add(ZkOverlay.create(marker, new byte[0]));
            if (!events.isEmpty()) {
                List<String> inboxes = registry.call(z -> z.getChildren(root + "/e", false));
                inboxes.removeAll(registry.gone(inboxes));
                for (String p : inboxes) {
                    // Registered together with the change, so that the run waits for the delivery.
                    String ticket = ZooKeeperRegistry.eventTicket(p, unique);
                    all.add(ZkOverlay.create(ZooKeeperRegistry.registration(run, ticket), new byte[0]));
                    all.add(Op.create(inbox(run, p) + "/e-",
                            encodeEvents(events, ShadowZooKeeper.currentSpan(), ticket),
                            ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT_SEQUENTIAL));
                }
            }
            try {
                registry.call(z -> z.multi(all));
            } catch (KeeperException.BadVersionException | KeeperException.NodeExistsException e) {
                // Caused by another commit, or by an earlier attempt of this one whose answer was lost.
                if (registry.call(z -> z.exists(marker, false)) == null) {
                    return false;
                }
            } catch (KeeperException.NoNodeException e) {
                if (!registry.isRunning(run)) {
                    throw new PilotAbortedError("pilot run " + run + " is over");
                }
                return false;
            }
            registry.client().delete(marker, -1, (rc, p, c) -> { }, null);
            RunRecorder.changedZooKeeper(run, (int) events.stream()
                    .filter(e -> !e.get(0).equals(EventType.NodeChildrenChanged.name())).count());
            return true;
        }
    }
}
