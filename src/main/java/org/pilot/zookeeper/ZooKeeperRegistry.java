package org.pilot.zookeeper;

import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.KeeperException;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.ZooKeeper;
import org.apache.zookeeper.data.Stat;
import org.pilot.Observation;
import org.pilot.PilotConfig;
import org.pilot.Policy;
import org.pilot.RunResult;
import org.pilot.STATUS;
import org.pilot.concurrency.PilotRegistry;
import org.pilot.concurrency.ThreadManager;
import org.pilot.trace.Recording;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.function.IntConsumer;

/**
 * Status registry on ZooKeeper.
 *
 * <pre>
 * /pilot-id-max              last allocated id
 * /pilot-id/ID               a running pilot, with its policy; deleting it ends the run on every node
 * /pilot-id/ID/NAME          work of the run, see Ticket; NAME starts with the process
 * /pilot-processes/PROCESS   ephemeral: the processes that are alive
 * /pilot-results/ID          final status, kept for the last runs
 * /pilot-results/ID/error-N  reported errors
 * /pilot-results/ID/seen-N   observations, several in each node
 * /pilot-recording           id of the last real recovery that was recorded, see Recording
 * </pre>
 *
 * The registrations of work are not ephemeral. If they were, the threads of a process that
 * crashed, or whose session expired, would look like finished ones, and the run like a success.
 */
public class ZooKeeperRegistry implements PilotRegistry, Watcher, AutoCloseable {
    public static final String MAX_ID = "/pilot-id-max";
    public static final String RUNS = "/pilot-id";
    public static final String RESULTS = "/pilot-results";
    static final String PROCESSES = "/pilot-processes";
    static final String RECORDING = "/pilot-recording";

    private static final Logger LOG = LoggerFactory.getLogger(ZooKeeperRegistry.class);
    private static final int SESSION_TIMEOUT_MS = 30_000;
    private static final int CONNECT_TIMEOUT_MS = 10_000;
    private static final int RETRY_PAUSE_MS = 100;
    private static final int KEPT_RESULTS = 50;
    private static final int MAX_NODE_BYTES = 200_000; // znodes are limited to 1 MB
    private static final String ERROR = "error-";
    private static final String SEEN = "seen-";

    private final String connect;
    private final String process;
    private final List<IntConsumer> listeners = new CopyOnWriteArrayList<>();
    /** Runs for which this process is notified of the end. */
    private final Set<String> known = new HashSet<>();
    /** When a process that has registrations was first found missing. */
    private final Map<String, Long> missing = new ConcurrentHashMap<>();
    private final ScheduledExecutorService refresher = Executors.newSingleThreadScheduledExecutor(r -> {
        Thread t = new Thread(r, "pilot-registry");
        t.setDaemon(true);
        return t;
    });
    private ZooKeeper zk;
    private boolean announced;
    private volatile CountDownLatch connected;
    private boolean closed;

    public ZooKeeperRegistry(String connect) throws IOException {
        this(connect, ThreadManager.processName());
    }

    ZooKeeperRegistry(String connect, String process) throws IOException {
        this.connect = connect;
        this.process = process;
        try {
            for (String path : new String[]{PROCESSES, RUNS, RESULTS}) {
                createIfAbsent(path, "");
            }
            createIfAbsent(MAX_ID, "0");
            createIfAbsent(RECORDING, "0");
            refresh();
        } catch (KeeperException | InterruptedException e) {
            throw new IOException("Cannot initialize the pilot registry at " + connect, e);
        }
    }

    // ---- connection ----

    /** The live client; opens a new session if the last one expired. */
    private synchronized ZooKeeper connection() throws IOException, InterruptedException {
        if (closed) {
            throw new IllegalStateException("the pilot registry is closed");
        }
        if (zk == null || !zk.getState().isAlive()) {
            CountDownLatch latch = new CountDownLatch(1);
            connected = latch;
            announced = false;
            zk = new ZooKeeper(connect, SESSION_TIMEOUT_MS, this);
            if (!latch.await(CONNECT_TIMEOUT_MS, TimeUnit.MILLISECONDS)) {
                zk.close();
                zk = null;
                throw new IOException("No connection to ZooKeeper at " + connect);
            }
        }
        return zk;
    }

    ZooKeeper client() throws KeeperException, IOException, InterruptedException {
        ZooKeeper z = connection();
        announce(z);
        return z;
    }

    private synchronized void announce(ZooKeeper z) throws KeeperException, InterruptedException {
        if (announced || z != zk) {
            return;
        }
        try {
            z.create(PROCESSES, new byte[0], ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
        } catch (KeeperException.NodeExistsException e) {
            // the usual case
        }
        createEphemeral(z, PROCESSES + "/" + process);
        announced = true;
    }

    /**
     * Also replaces a node that is left over from an earlier session, and would be deleted with that
     * session.
     */
    static void createEphemeral(ZooKeeper z, String path) throws KeeperException, InterruptedException {
        while (true) {
            try {
                z.create(path, new byte[0], ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL);
                return;
            } catch (KeeperException.NodeExistsException e) {
                Stat s = z.exists(path, false);
                if (s != null && s.getEphemeralOwner() == z.getSessionId()) {
                    return;
                }
                try {
                    z.delete(path, -1);
                } catch (KeeperException.NoNodeException gone) {
                    // the session has expired in the meantime
                }
            }
        }
    }

    interface Call<T> {
        T run(ZooKeeper zk) throws KeeperException, InterruptedException;
    }

    static boolean isConnectionProblem(KeeperException e) {
        switch (e.code()) {
            case CONNECTIONLOSS:
            case SESSIONEXPIRED:
            case SESSIONMOVED:
            case OPERATIONTIMEOUT:
                return true;
            default:
                return false;
        }
    }

    /**
     * Repeats a call while there is no connection. The call may have succeeded before the connection was
     * lost, so it must be repeatable.
     */
    <T> T call(Call<T> c) throws KeeperException, InterruptedException, IOException {
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(PilotConfig.zkRetryMillis());
        while (true) {
            try {
                return c.run(client());
            } catch (KeeperException e) {
                if (!isConnectionProblem(e) || System.nanoTime() - deadline > 0) {
                    throw e;
                }
            } catch (IOException e) {
                if (System.nanoTime() - deadline > 0) {
                    throw e;
                }
            }
            Thread.sleep(RETRY_PAUSE_MS);
        }
    }

    @Override
    public void process(WatchedEvent event) {
        if (event.getState() == Event.KeeperState.SyncConnected && connected != null) {
            connected.countDown();
        }
        if (event.getState() == Event.KeeperState.Expired
                || event.getType() == Event.EventType.NodeChildrenChanged && RUNS.equals(event.getPath())
                || event.getType() == Event.EventType.NodeDataChanged && RECORDING.equals(event.getPath())) {
            refreshSoon(0);
        }
    }

    private void refreshSoon(long delay) {
        try {
            refresher.schedule(() -> {
                try {
                    refresh();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } catch (KeeperException | IOException e) {
                    LOG.warn("Cannot follow the pilot runs; trying again", e);
                    refreshSoon(1_000);
                } catch (IllegalStateException e) {
                    LOG.debug("The registry was closed", e);
                }
            }, delay, TimeUnit.MILLISECONDS);
        } catch (java.util.concurrent.RejectedExecutionException e) {
            LOG.debug("The registry was closed", e);
        }
    }

    /**
     * Sets the watches again, and reports the runs that have ended since the last call and the last
     * recording.
     */
    private void refresh() throws KeeperException, InterruptedException, IOException {
        List<String> ended;
        synchronized (known) {
            List<String> now = call(z -> z.getChildren(RUNS, this));
            ended = new ArrayList<>(known);
            ended.removeAll(now);
            known.clear();
            known.addAll(now);
        }
        Stat stat = new Stat();
        int recording = Integer.parseInt(text(call(z -> z.getData(RECORDING, this, stat))));
        Recording.follow(recording, System.currentTimeMillis() - stat.getMtime());
        for (String id : ended) {
            for (IntConsumer l : listeners) {
                l.accept(Integer.parseInt(id));
            }
        }
    }

    @Override
    public void follow(int id) throws KeeperException, InterruptedException, IOException {
        synchronized (known) {
            known.add(String.valueOf(id)); // the run may have been created and ended since the last refresh
        }
        if (!isRunning(id)) {
            refreshSoon(0);
        }
    }

    void createIfAbsent(String path, String data) throws KeeperException, InterruptedException, IOException {
        call(z -> {
            try {
                return z.create(path, bytes(data), ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
            } catch (KeeperException.NodeExistsException e) {
                return path; // another node has already created it
            }
        });
    }

    // ---- runs ----

    @Override
    public int createRun(Policy policy) throws KeeperException, InterruptedException, IOException {
        while (true) {
            Stat stat = new Stat();
            int id = Integer.parseInt(text(call(z -> z.getData(MAX_ID, false, stat))).trim()) + 1;
            try {
                call(z -> z.setData(MAX_ID, bytes(String.valueOf(id)), stat.getVersion()));
            } catch (KeeperException.BadVersionException e) {
                continue; // a concurrent pilot run took this id
            }
            createIfAbsent(RESULTS + "/" + id, "RUNNING");
            createIfAbsent(RUNS + "/" + id, policy.toString());
            // Shadow state belongs to one run at a time, the one with the largest id. Every starter checks
            // this after it has created its own node, so that two concurrent starters always detect each
            // other.
            int newest = id;
            for (String other : call(z -> z.getChildren(RUNS, false))) {
                newest = Math.max(newest, Integer.parseInt(other));
            }
            for (String other : call(z -> z.getChildren(RUNS, false))) {
                if (Integer.parseInt(other) < newest) {
                    finish(Integer.parseInt(other), STATUS.ABORTED, "superseded by run " + newest);
                }
            }
            if (newest != id) {
                throw new IllegalStateException("pilot run " + id + " was superseded by run " + newest);
            }
            pruneResults();
            return id;
        }
    }

    @Override
    public int startRecording() throws KeeperException, InterruptedException, IOException {
        while (true) {
            Stat stat = new Stat();
            int id = Integer.parseInt(text(call(z -> z.getData(RECORDING, false, stat)))) + 1;
            try {
                call(z -> z.setData(RECORDING, bytes(String.valueOf(id)), stat.getVersion()));
                return id;
            } catch (KeeperException.BadVersionException e) {
                // another recovery took this id
            }
        }
    }

    /**
     * The last recovery that was recorded.
     *
     * @param since a time
     * @return 0 if none has started since then
     */
    public int recordingSince(long since) throws KeeperException, InterruptedException, IOException {
        Stat stat = new Stat();
        int id = Integer.parseInt(text(call(z -> z.getData(RECORDING, false, stat))));
        return stat.getMtime() >= since ? id : 0;
    }

    private void pruneResults() throws KeeperException, InterruptedException, IOException {
        List<Integer> ids = results();
        for (int id : ids.subList(0, Math.max(0, ids.size() - KEPT_RESULTS))) {
            deleteTree(RESULTS + "/" + id);
        }
    }

    @Override
    public boolean isRunning(int id) throws KeeperException, InterruptedException, IOException {
        return call(z -> z.exists(RUNS + "/" + id, false)) != null;
    }

    @Override
    public Policy policy(int id) throws KeeperException, InterruptedException, IOException {
        try {
            return Policy.parse(text(call(z -> z.getData(RUNS + "/" + id, false, null))));
        } catch (KeeperException.NoNodeException e) {
            return Policy.defaults();
        }
    }

    static String registration(int id, String thread) {
        return RUNS + "/" + id + "/" + thread;
    }

    @Override
    public void register(int id, String thread) throws KeeperException, InterruptedException, IOException {
        call(z -> {
            try {
                return z.create(registration(id, thread), new byte[0], ZooDefs.Ids.OPEN_ACL_UNSAFE,
                        CreateMode.PERSISTENT);
            } catch (KeeperException.NodeExistsException e) {
                return thread; // created by an earlier attempt whose answer was lost, since names are unique
            }
        });
    }

    @Override
    public void deregister(int id, String thread) throws KeeperException, InterruptedException, IOException {
        call(z -> {
            try {
                z.delete(registration(id, thread), -1);
            } catch (KeeperException.NoNodeException e) {
                // the run has already ended
            }
            return null;
        });
    }

    private static final String EVENT = "event@";

    /** Name for the registration of an event that the process receiver has yet to handle. */
    static String eventTicket(String receiver, String unique) {
        return EVENT + receiver + "@" + unique;
    }

    /** The process that executes the work of a registration. */
    private static String processOf(String registration) {
        return registration.startsWith(EVENT) ? registration.split("@")[1]
                : registration.substring(0, registration.lastIndexOf('-'));
    }

    @Override
    public boolean isThread(String registration) {
        return !registration.startsWith(EVENT);
    }

    @Override
    public List<String> threads(int id) throws KeeperException, InterruptedException, IOException {
        try {
            return call(z -> z.getChildren(RUNS + "/" + id, false));
        } catch (KeeperException.NoNodeException e) {
            return null;
        }
    }

    /**
     * Registrations of processes that no longer exist. A process that has only lost its session
     * reconnects at once, so it is given some time.
     */
    @Override
    public List<String> abandoned(List<String> registrations)
            throws KeeperException, InterruptedException, IOException {
        Set<String> processes = new HashSet<>();
        registrations.forEach(r -> processes.add(processOf(r)));
        Set<String> gone = gone(processes);
        List<String> abandoned = new ArrayList<>(registrations);
        abandoned.removeIf(r -> !gone.contains(processOf(r)));
        return abandoned;
    }

    /** The processes that have been missing for longer than this time. */
    Set<String> gone(Collection<String> processes) throws KeeperException, InterruptedException, IOException {
        Set<String> alive = new HashSet<>(call(z -> z.getChildren(PROCESSES, false)));
        missing.keySet().removeAll(alive);
        Set<String> gone = new HashSet<>();
        long now = System.nanoTime();
        for (String p : processes) {
            if (!alive.contains(p)) {
                Long since = missing.putIfAbsent(p, now);
                if (since != null
                        && now - since > TimeUnit.MILLISECONDS.toNanos(PilotConfig.processGraceMillis())) {
                    gone.add(p);
                }
            }
        }
        return gone;
    }

    // ---- results ----

    @Override
    public void reportError(int id, String error) throws KeeperException, InterruptedException, IOException {
        byte[] data = bytes(error);
        add(id, ERROR, data.length > MAX_NODE_BYTES ? Arrays.copyOf(data, MAX_NODE_BYTES) : data);
    }

    private void add(int id, String kind, byte[] data) throws KeeperException, InterruptedException, IOException {
        call(z -> z.create(RESULTS + "/" + id + "/" + kind, data, ZooDefs.Ids.OPEN_ACL_UNSAFE,
                CreateMode.PERSISTENT_SEQUENTIAL));
    }

    /** The contents of the nodes of one kind, in the order in which they were added. */
    private List<String> all(int id, String kind) throws KeeperException, InterruptedException, IOException {
        List<String> all = new ArrayList<>();
        try {
            List<String> names = call(z -> z.getChildren(RESULTS + "/" + id, false));
            Collections.sort(names);
            for (String name : names) {
                if (name.startsWith(kind)) {
                    all.add(text(call(z -> z.getData(RESULTS + "/" + id + "/" + name, false, null))));
                }
            }
        } catch (KeeperException.NoNodeException e) {
            // no such run
        }
        return all;
    }

    @Override
    public List<String> errors(int id) throws KeeperException, InterruptedException, IOException {
        return all(id, ERROR);
    }

    @Override
    public long firstError(int id) throws KeeperException, InterruptedException, IOException {
        try {
            List<String> names = call(z -> z.getChildren(RESULTS + "/" + id, false));
            Collections.sort(names);
            for (String name : names) {
                if (name.startsWith(ERROR)) {
                    return call(z -> z.exists(RESULTS + "/" + id + "/" + name, false)).getCtime();
                }
            }
        } catch (KeeperException.NoNodeException e) {
            LOG.debug("No result of pilot run {}", id);
        }
        return 0;
    }

    @Override
    public void observe(int id, List<Observation> observations)
            throws KeeperException, InterruptedException, IOException {
        StringBuilder b = new StringBuilder();
        try {
            for (Observation o : observations) {
                b.append(o.encode()).append('\n');
                if (b.length() > MAX_NODE_BYTES) {
                    add(id, SEEN, bytes(b.toString()));
                    b.setLength(0);
                }
            }
            if (b.length() > 0) {
                add(id, SEEN, bytes(b.toString()));
            }
        } catch (KeeperException.NoNodeException e) {
            LOG.debug("The result of pilot run {} was removed", id);
        }
    }

    @Override
    public List<Observation> observations(int id, int skip)
            throws KeeperException, InterruptedException, IOException {
        List<Observation> all = new ArrayList<>();
        for (String batch : all(id, SEEN)) {
            for (String line : batch.split("\n")) {
                all.add(Observation.decode(line));
            }
        }
        return new ArrayList<>(all.subList(Math.min(skip, all.size()), all.size()));
    }

    @Override
    public RunResult result(int id) throws KeeperException, InterruptedException, IOException {
        Stat stat = new Stat();
        try {
            String status = text(call(z -> z.getData(RESULTS + "/" + id, false, stat)));
            return RunResult.parse(status, stat.getCtime(),
                    stat.getVersion() == 0 ? System.currentTimeMillis() : stat.getMtime());
        } catch (KeeperException.NoNodeException e) {
            return null;
        }
    }

    public List<Integer> results() throws KeeperException, InterruptedException, IOException {
        List<Integer> ids = new ArrayList<>();
        for (String id : call(z -> z.getChildren(RESULTS, false))) {
            ids.add(Integer.parseInt(id));
        }
        Collections.sort(ids);
        return ids;
    }

    @Override
    public STATUS finish(int id, STATUS status, String detail)
            throws KeeperException, InterruptedException, IOException {
        String result = detail == null || detail.isEmpty() ? status.name() : status.name() + ": " + detail;
        STATUS recorded = status;
        try {
            // createRun writes "RUNNING" as version 0, so only the first caller succeeds.
            call(z -> z.setData(RESULTS + "/" + id, bytes(result), 0));
        } catch (KeeperException.BadVersionException e) {
            recorded = result(id).status;
        } catch (KeeperException.NoNodeException e) {
            LOG.debug("The result of pilot run {} was removed", id);
        }
        deleteTree(RUNS + "/" + id);
        deleteTree(ShadowZooKeeper.ROOT + "/" + id);
        return recorded;
    }

    void deleteTree(String path) throws KeeperException, InterruptedException, IOException {
        while (true) {
            try {
                for (String child : call(z -> z.getChildren(path, false))) {
                    deleteTree(path + "/" + child);
                }
                call(z -> {
                    z.delete(path, -1);
                    return null;
                });
                return;
            } catch (KeeperException.NoNodeException e) {
                return;
            } catch (KeeperException.NotEmptyException e) {
                // a phantom thread has registered in between, so its node is deleted as well
            }
        }
    }

    @Override
    public void onFinished(IntConsumer listener) {
        listeners.add(listener);
    }

    @Override
    public synchronized void close() throws InterruptedException {
        closed = true;
        refresher.shutdownNow();
        if (zk != null) {
            // The event was sent before the close.
            zk.delete(ZkOverlay.NODES + "/" + process, -1, (rc, p, c) -> { }, null);
            zk.close();
        }
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    private static String text(byte[] b) {
        return b == null ? "" : new String(b, StandardCharsets.UTF_8);
    }
}
