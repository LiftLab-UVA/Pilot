package org.pilot.concurrency;

import org.pilot.Observation;
import org.pilot.Policy;
import org.pilot.RunResult;
import org.pilot.STATUS;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntConsumer;

/** Registry for a single process, used by the tests. */
public class LocalRegistry implements PilotRegistry {
    private static final AtomicInteger IDS = new AtomicInteger();
    private static final AtomicInteger RECORDINGS = new AtomicInteger();

    private final Map<Integer, Set<String>> threads = new TreeMap<>();
    private final Map<Integer, List<String>> errors = new TreeMap<>();
    private final Map<Integer, Long> firstErrors = new TreeMap<>();
    private final Map<Integer, RunResult> results = new TreeMap<>();
    private final Map<Integer, Policy> policies = new TreeMap<>();
    private final Map<Integer, List<Observation>> observations = new TreeMap<>();
    private final List<IntConsumer> listeners = new CopyOnWriteArrayList<>();

    @Override
    public synchronized int createRun(Policy policy) {
        int id = IDS.incrementAndGet();
        policies.put(id, policy);
        observations.put(id, new ArrayList<>());
        results.put(id, new RunResult(STATUS.RUNNING, "", System.currentTimeMillis(), 0));
        threads.put(id, new TreeSet<>());
        return id;
    }

    @Override
    public int startRecording() {
        return RECORDINGS.incrementAndGet();
    }

    @Override
    public synchronized boolean isRunning(int id) {
        return threads.containsKey(id);
    }

    @Override
    public synchronized void register(int id, String thread) {
        Set<String> t = threads.get(id);
        if (t == null) {
            throw new IllegalStateException("pilot run " + id + " is over");
        }
        t.add(thread);
    }

    @Override
    public synchronized void deregister(int id, String thread) {
        Set<String> t = threads.get(id);
        if (t != null) {
            t.remove(thread);
        }
    }

    @Override
    public synchronized List<String> threads(int id) {
        Set<String> t = threads.get(id);
        return t == null ? null : new ArrayList<>(t);
    }

    @Override
    public synchronized void reportError(int id, String error) {
        firstErrors.putIfAbsent(id, System.currentTimeMillis());
        errors.computeIfAbsent(id, k -> new ArrayList<>()).add(error);
    }

    @Override
    public synchronized List<String> errors(int id) {
        return new ArrayList<>(errors.getOrDefault(id, new ArrayList<>()));
    }

    @Override
    public synchronized long firstError(int id) {
        return firstErrors.getOrDefault(id, 0L);
    }

    @Override
    public synchronized Policy policy(int id) {
        return policies.getOrDefault(id, Policy.defaults());
    }

    @Override
    public synchronized void observe(int id, List<Observation> o) {
        List<Observation> all = observations.get(id);
        if (all != null) { // null means that the run is over
            all.addAll(o);
        }
    }

    @Override
    public synchronized List<Observation> observations(int id, int skip) {
        List<Observation> all = observations.get(id);
        return new ArrayList<>(all.subList(skip, all.size()));
    }

    @Override
    public synchronized RunResult result(int id) {
        RunResult r = results.get(id);
        return r == null || r.status != STATUS.RUNNING ? r
                : new RunResult(r.status, r.detail, r.startMillis, System.currentTimeMillis());
    }

    @Override
    public STATUS finish(int id, STATUS status, String detail) {
        STATUS recorded;
        synchronized (this) {
            RunResult r = results.get(id);
            if (r.status == STATUS.RUNNING) {
                results.put(id, new RunResult(status, detail == null ? "" : detail, r.startMillis,
                        System.currentTimeMillis()));
            }
            recorded = results.get(id).status;
            if (threads.remove(id) == null) {
                return recorded;
            }
        }
        listeners.forEach(l -> l.accept(id));
        return recorded;
    }

    @Override
    public void onFinished(IntConsumer listener) {
        listeners.add(listener);
    }
}
