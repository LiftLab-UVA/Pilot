package org.pilot.zookeeper;

import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.Watcher.Event.EventType;
import org.apache.zookeeper.Watcher.Event.KeeperState;
import org.apache.zookeeper.ZooKeeper;
import org.pilot.PilotConfig;
import org.pilot.PilotUtil;
import org.pilot.concurrency.PilotAbortedError;
import org.pilot.concurrency.PilotRuns;
import org.pilot.concurrency.ThreadManager;
import org.pilot.concurrency.Ticket;
import org.pilot.trace.Recording;
import org.pilot.trace.TraceRecorder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * The watches of this process, and the watches that each pilot run has already used.
 *
 * A run starts with the watches that production has set. A change by the run fires them only for
 * the run, in pilot mode. For production they stay armed. Watches that the watchers of the run
 * register afterwards belong to the run, and later registrations of production are not visible to
 * it. The guarantees of ZooKeeper also hold in a run: a watch fires once, and only for changes that
 * were not visible to the read that has set it.
 */
final class ZkWatches {
    private static final Logger LOG = LoggerFactory.getLogger(ZkWatches.class);

    /** Watches for data and existence, and watches for children. */
    static final int DATA = 0;
    static final int CHILDREN = 1;

    private static final long PENDING = Long.MAX_VALUE;

    private ZkWatches() {
    }

    /**
     * The watcher that is passed to the real client. The client removes duplicates by equality, so
     * wrappers are equal if their targets are.
     */
    static final class Watch implements Watcher {
        final ZooKeeper zk;
        final Watcher target;
        final int run; // 0 for production

        Watch(ZooKeeper zk, Watcher target, int run) {
            this.zk = zk;
            this.target = target;
            this.run = run;
        }

        @Override
        public void process(WatchedEvent e) {
            if (e.getType() == EventType.None) {
                if (run == 0) {
                    target.process(e);
                }
            } else if (run == 0) {
                disarm(this, e);
                try (Scope ignored = Recording.event(change(zk, e))) {
                    target.process(e);
                }
            } else {
                // Watchers of a run are compared like in the run.
                boolean armed;
                try (Scope ignored = PilotUtil.getPilotContextInternal(Context.root(), run).makeCurrent()) {
                    armed = disarm(this, e);
                }
                if (armed) {
                    enqueue(run, null, null, e.getType() + " " + e.getPath(), () -> fire(zk, target, e));
                }
            }
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof Watch && ((Watch) o).zk == zk && ((Watch) o).run == run
                    && ((Watch) o).target.equals(target);
        }

        @Override
        public int hashCode() {
            return 31 * target.hashCode() + run;
        }
    }

    /** One registration that has not fired. */
    private static final class Arming {
        final long order = ORDER.incrementAndGet();
        /** For a watch of a run: the last change that was visible to the read that has set it. */
        long since = PENDING;
        /** For a watch of production: the runs for which it has already fired. */
        final Set<Integer> firedFor = new HashSet<>();
    }

    private static final AtomicLong ORDER = new AtomicLong();

    /** The watches by full path in ZooKeeper. The arrays are only used under the lock of the path. */
    private static final Map<String, Map<Watch, Arming[]>> WATCHES = new ConcurrentHashMap<>();

    /** The changes of a run to the watches of this process. */
    private static final class View {
        /** The last change by the run that concerns watches of one kind on a path. */
        final Map<String, ZkOverlay.Change> last = new ConcurrentHashMap<>();
        /** By sort of watch: the order number up to which registrations of production also apply to the run. */
        final Map<String, Long> inherits = new ConcurrentHashMap<>();
    }

    private static final Map<Integer, View> VIEWS = new ConcurrentHashMap<>();
    /** When a watch of production fired and was not registered again yet. Only kept while there are runs. */
    private static final Map<String, Long> GAPS = new ConcurrentHashMap<>();

    /** Delivers events in order, like the event thread of a client. */
    private static final ExecutorService EVENTS = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "pilot-zk-events");
        t.setDaemon(true);
        return t;
    });

    static {
        ThreadManager.onCleanup(id -> {
            VIEWS.remove(id);
            if (VIEWS.isEmpty()) {
                GAPS.clear();
            }
            remove(w -> w.run == id);
        });
    }

    private static void remove(java.util.function.Predicate<Watch> which) {
        for (String key : WATCHES.keySet()) {
            WATCHES.computeIfPresent(key, (k, m) -> {
                m.keySet().removeIf(which);
                return m.isEmpty() ? null : m;
            });
        }
    }

    private static View view(int run) {
        if (PilotRuns.isAborted(run)) {
            return new View(); // the run has ended, so its entry would not be removed any more
        }
        return VIEWS.computeIfAbsent(run, k -> new View());
    }

    private static String at(String key, int kind) {
        return kind + key;
    }

    private static boolean concerns(EventType type, int kind) {
        return type == EventType.NodeDeleted || (type == EventType.NodeChildrenChanged) == (kind == CHILDREN);
    }

    // ---- registration ----

    /**
     * Before the read that sets a watch, so that no change after the read is missed.
     *
     * @return whether the watch was not armed before
     */
    static boolean arm(String key, Watch w, int kind) {
        boolean[] fresh = new boolean[1];
        WATCHES.compute(key, (k, m) -> {
            Map<Watch, Arming[]> watches = m == null ? new HashMap<>() : m;
            Arming[] a = watches.computeIfAbsent(w, x -> new Arming[2]);
            if (a[kind] == null) {
                a[kind] = new Arming();
                fresh[0] = true;
            }
            return watches;
        });
        return fresh[0];
    }

    /** After the read has failed. */
    static void unarm(String key, Watch w, int kind) {
        WATCHES.computeIfPresent(key, (k, m) -> {
            clear(m, w, kind);
            return m.isEmpty() ? null : m;
        });
    }

    private static boolean clear(Map<Watch, Arming[]> m, Watch w, int kind) {
        Arming[] a = m.get(w);
        if (a == null || a[kind] == null) {
            return false;
        }
        a[kind] = null;
        if (a[1 - kind] == null) {
            m.remove(w);
        }
        return true;
    }

    /**
     * Called after a read of production: fires the watch for the runs with a change for which there was
     * no watch.
     */
    static void registered(String key, Watch w, int kind) {
        if (VIEWS.isEmpty()) {
            return;
        }
        GAPS.remove(at(key, kind));
        VIEWS.forEach((run, view) -> {
            ZkOverlay.Change[] missed = new ZkOverlay.Change[1];
            WATCHES.computeIfPresent(key, (k, m) -> {
                Arming[] a = m.get(w);
                ZkOverlay.Change c = view.last.get(at(key, kind));
                if (a != null && a[kind] != null && c != null && inherits(run, view, key, kind, w, a[kind])) {
                    missed[0] = c;
                }
                return m;
            });
            if (missed[0] != null) {
                ZkOverlay.Change c = missed[0];
                enqueue(run, c.spanId, null, c.type + " " + key, () -> fire(w.zk, w.target, event(c.type, w.zk, key)));
            }
        });
    }

    /**
     * Called after a read of a run.
     *
     * @param since the last change of the run to the node that was visible to the read
     */
    static void registered(String key, Watch w, int kind, long since) {
        View view = view(w.run);
        ZkOverlay.Change[] missed = new ZkOverlay.Change[1];
        WATCHES.compute(key, (k, m) -> {
            Map<Watch, Arming[]> watches = m == null ? new HashMap<>() : m;
            Arming[] a = watches.computeIfAbsent(w, x -> new Arming[2]);
            ZkOverlay.Change c = view.last.get(at(key, kind));
            if (c != null && c.zxid > since) {
                if (a[kind] != null) {
                    missed[0] = c;
                    a[kind] = null;
                }
            } else {
                if (a[kind] == null) { // an earlier registration of the same watcher has just fired
                    a[kind] = new Arming();
                }
                if (a[kind].since == PENDING) {
                    a[kind].since = since;
                }
            }
            view.inherits.putIfAbsent(sort(key, kind, w), ORDER.get());
            if (a[DATA] == null && a[CHILDREN] == null) {
                watches.remove(w);
            }
            return watches.isEmpty() ? null : watches;
        });
        if (missed[0] != null) {
            ZkOverlay.Change c = missed[0];
            Ticket ticket = Ticket.register();
            enqueue(w.run, c.spanId, ticket, c.type + " " + key, () -> fire(w.zk, w.target, event(c.type, w.zk, key)));
        }
    }

    /** Called when production has closed a client. */
    static void closed(ZooKeeper zk) {
        Set<Integer> runs = new TreeSet<>();
        WATCHES.values().forEach(m -> {
            for (Watch w : new ArrayList<>(m.keySet())) {
                if (w.zk == zk && w.run != 0) {
                    runs.add(w.run);
                }
            }
        });
        remove(w -> w.zk == zk);
        for (int run : runs) {
            // Called when production starts again with a new session. The run keeps its state.
            PilotRuns.abort(run, "production closed the ZooKeeper client that the run uses");
        }
    }

    // ---- which watches of production a run inherits ----

    /** Whether a watch of production also applies to the run. Called under the lock of the path. */
    private static boolean inherits(int run, View view, String key, int kind, Watch w, Arming a) {
        if (a.firedFor.contains(run)) {
            return false;
        }
        String sort = sort(key, kind, w);
        Long last = view.inherits.get(sort);
        if (last != null && a.order > last) {
            return false; // the run has already registered this watch again itself
        }
        a.firedFor.add(run);
        view.inherits.putIfAbsent(sort, ORDER.get());
        return true;
    }

    /**
     * Watches of one sort on a path replace each other. A watcher is often registered again as a new
     * object, but with the same class and the same classes of wrapped watchers.
     */
    private static String sort(String key, int kind, Watch w) {
        StringBuilder s = new StringBuilder(at(key, kind));
        Watcher t = w.target;
        for (int depth = 0; t != null && depth < 4; depth++) {
            s.append('|').append(t.getClass().getName());
            t = wrapped(t);
        }
        return s.toString();
    }

    private static final ClassValue<Optional<Field>> WRAPPED = new ClassValue<Optional<Field>>() {
        @Override
        protected Optional<Field> computeValue(Class<?> c) {
            for (Field f : c.getDeclaredFields()) {
                if (Watcher.class.isAssignableFrom(f.getType()) && !Modifier.isStatic(f.getModifiers())
                        && !f.isSynthetic()) {
                    f.setAccessible(true);
                    return Optional.of(f);
                }
            }
            return Optional.empty();
        }
    };

    private static Watcher wrapped(Watcher w) {
        Optional<Field> f = WRAPPED.get(w.getClass());
        try {
            return f.isPresent() ? (Watcher) f.get().get(w) : null;
        } catch (IllegalAccessException e) {
            throw new IllegalStateException(e);
        }
    }

    // ---- events ----

    /**
     * Called when the real client has fired a watch.
     *
     * @return whether it was still armed
     */
    private static boolean disarm(Watch w, WatchedEvent e) {
        String key = ShadowZooKeeper.key(w.zk, e.getPath());
        boolean[] armed = new boolean[1];
        WATCHES.computeIfPresent(key, (k, m) -> {
            for (int kind : new int[]{DATA, CHILDREN}) {
                if (concerns(e.getType(), kind) && clear(m, w, kind)) {
                    armed[0] = true;
                    if (w.run == 0 && !VIEWS.isEmpty()) {
                        GAPS.put(at(key, kind), System.nanoTime());
                    }
                }
            }
            return m.isEmpty() ? null : m;
        });
        return armed[0];
    }

    /**
     * Called when a run has changed nodes, in any process. The ticket was registered for the delivery in
     * this process.
     */
    static void deliver(int run, String spanId, String ticket, List<ZkOverlay.Change> changes) {
        enqueue(run, spanId, Ticket.adopt(run, ticket), changes.size() + " change(s), " + changes.get(0).type + " "
                + changes.get(0).path, () -> changes.forEach(c -> deliver(run, c)));
    }

    private static void deliver(int run, ZkOverlay.Change c) {
        View view = view(run);
        List<Watch> fired = new ArrayList<>();
        boolean[] gap = new boolean[1];
        WATCHES.compute(c.path, (k, m) -> {
            for (int kind : new int[]{DATA, CHILDREN}) {
                if (!concerns(c.type, kind)) {
                    continue;
                }
                view.last.put(at(c.path, kind), c);
                boolean met = false;
                for (Watch w : m == null ? new ArrayList<Watch>() : new ArrayList<>(m.keySet())) {
                    Arming a = m.get(w)[kind];
                    if (a == null) {
                        continue;
                    }
                    met |= w.run == 0;
                    if (w.run == 0 ? inherits(run, view, c.path, kind, w, a) : w.run == run && c.zxid > a.since) {
                        if (w.run != 0) {
                            clear(m, w, kind);
                        }
                        if (fired.stream().noneMatch(f -> f.zk == w.zk && f.target.equals(w.target))) {
                            fired.add(w);
                        }
                    }
                }
                Long since = GAPS.get(at(c.path, kind));
                gap[0] |= !met && since != null && System.nanoTime() - since
                        < TimeUnit.MILLISECONDS.toNanos(PilotConfig.handoffWaitMillis());
            }
            return m == null || m.isEmpty() ? null : m;
        });
        if (gap[0]) {
            // The watcher of production is about to register again, and gets the change after that.
            Ticket.register().closeAfter(PilotConfig.handoffWaitMillis());
        }
        for (Watch w : fired) {
            fire(w.zk, w.target, event(c.type, w.zk, c.path));
        }
    }

    private static WatchedEvent event(EventType type, ZooKeeper zk, String key) {
        String path = key.substring(ShadowZooKeeper.chroot(zk).length());
        return new WatchedEvent(type, KeeperState.SyncConnected, path.isEmpty() ? "/" : path);
    }

    /** @param ticket null to register one on the event thread */
    private static void enqueue(int run, String spanId, Ticket ticket, String what, Runnable r) {
        EVENTS.execute(() -> {
            if (PilotRuns.isAborted(run)) {
                return; // removes the watch with all its registrations
            }
            try (Scope ignored = PilotUtil.enterRemote(run, spanId, null, ticket, what)) {
                r.run();
            } catch (PilotAbortedError x) {
                LOG.debug("The run of an event is over", x);
            }
        });
    }

    /** The name of a watcher call in the execution tree. */
    private static String change(ZooKeeper zk, WatchedEvent e) {
        return change(e.getType(), ShadowZooKeeper.key(zk, e.getPath()));
    }

    static String change(EventType type, String key) {
        return type + " " + key;
    }

    private static void fire(ZooKeeper zk, Watcher target, WatchedEvent e) {
        try (Scope ignored = TraceRecorder.child(Context.current(), change(zk, e)).makeCurrent()) {
            target.process(e);
        } catch (PilotAbortedError x) {
            LOG.debug("A watcher was stopped", x);
        } catch (Throwable x) {
            PilotUtil.error(x);
        }
    }
}
