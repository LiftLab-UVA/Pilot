package org.pilot.concurrency;

import org.pilot.concurrency.Checkpoint.Frame;

import java.lang.management.ManagementFactory;
import java.lang.management.MonitorInfo;
import java.lang.management.ThreadInfo;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * A micro-forked thread and the locks that it inherits from the original, which holds them while it
 * waits.
 *
 * In production, no other thread can acquire these locks until the original releases them. In the
 * run, the fork takes the place of the original, so it has to own these locks and be able to
 * release them. The locks are not known in advance, so the fork takes over the pilot side of a lock
 * when it first uses the lock. Until then, the lock of the original excludes the other threads of
 * the run; afterwards, the fork does.
 */
final class Fork {
    final Thread original;
    /** The position where the original waits. */
    final List<Frame> origin;
    /** How often the original has entered each monitor, by identity hash code. */
    private final Map<Integer, Integer> monitors;
    volatile Thread phantom;

    /** The gates that the fork has used, and whether the original holds the real lock. */
    private final Map<PhantomGate, Boolean> used = new ConcurrentHashMap<>();

    Fork(Thread original, List<Frame> origin, Map<Integer, Integer> monitors) {
        this.original = original;
        this.origin = origin;
        this.monitors = monitors;
    }

    /** Whether the original is still at the position where it was forked, and so holds the same locks. */
    boolean isInPlace() {
        return ServiceThreads.of(original).frames().equals(origin); // each activation has its own frames object
    }

    int monitorHolds(Object o) {
        return monitors.getOrDefault(System.identityHashCode(o), 0);
    }

    boolean hasUsed(PhantomGate g) {
        return used.containsKey(g);
    }

    void use(PhantomGate g, boolean inherited) {
        used.put(g, inherited);
    }

    /** Whether the fork replaces its original for the lock of g. */
    boolean hasInherited(PhantomGate g) {
        return used.getOrDefault(g, false) && isInPlace();
    }

    /** The forks that have taken over the lock of g from an original that still holds it. */
    static List<Fork> heirs(Collection<Fork> forks, PhantomGate g) {
        List<Fork> heirs = new ArrayList<>();
        for (Fork f : forks) {
            if (f.hasInherited(g)) {
                heirs.add(f);
            }
        }
        return heirs;
    }

    /** The monitors that t has entered, with their counts, including the one that it waits for. */
    static Map<Integer, Integer> monitorsOf(Thread t) {
        Map<Integer, Integer> held = new HashMap<>();
        ThreadInfo info = ManagementFactory.getThreadMXBean().getThreadInfo(new long[]{t.getId()}, true, false)[0];
        if (info != null) {
            for (MonitorInfo m : info.getLockedMonitors()) {
                held.merge(m.getIdentityHashCode(), 1, Integer::sum);
            }
        }
        return held;
    }
}
