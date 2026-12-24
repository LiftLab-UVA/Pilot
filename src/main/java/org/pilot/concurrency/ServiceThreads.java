package org.pilot.concurrency;

import org.pilot.concurrency.Checkpoint.Frame;

import java.lang.ref.WeakReference;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.function.BiPredicate;

/**
 * Production threads with checkpoints: the position where they wait, and the loop in which they
 * waited last.
 *
 * This code runs in production threads, so it only uses locks that are held for a few instructions.
 */
final class ServiceThreads {
    /** The state of one thread. */
    static final class Stack {
        private final ArrayList<Frame> frames = new ArrayList<>();
        private int holds;
        private boolean known;
        /** The frames of the last wait without their locals, so that no objects are kept alive. */
        private List<Visit> last = Collections.emptyList();

        synchronized List<Frame> frames() {
            return new ArrayList<>(frames);
        }

        synchronized int holds() {
            return holds;
        }

        private synchronized List<Visit> last() {
            return last;
        }
    }

    private static final class Visit {
        final Frame method; // without self and locals
        final WeakReference<Object> self;

        Visit(Frame f) {
            method = new Frame(f.method, f.signature, null, f.callSite, f.kind, null);
            self = new WeakReference<>(f.self);
        }
    }

    /** Only threads that have had a checkpoint. */
    private static final Map<Thread, Stack> STACKS = Collections.synchronizedMap(new WeakHashMap<>());
    private static final ThreadLocal<Stack> STACK = ThreadLocal.withInitial(Stack::new);

    private ServiceThreads() {
    }

    static void push(Frame f) {
        Stack s = STACK.get();
        boolean waits = f.waitKind() != Checkpoint.CALL;
        if (!s.known) {
            s.known = true;
            STACKS.put(Thread.currentThread(), s);
        }
        synchronized (s) {
            s.frames.add(f);
            if (waits) {
                s.holds = 1;
                if (s.frames.get(0).isRoot()) {
                    List<Visit> v = new ArrayList<>(s.frames.size());
                    s.frames.forEach(x -> v.add(new Visit(x)));
                    s.last = v;
                }
            }
        }
        if (waits) {
            Handoffs.arrived();
        }
    }

    static void pop() {
        Stack s = STACK.get();
        synchronized (s) {
            if (!s.frames.isEmpty()) {
                s.frames.remove(s.frames.size() - 1);
            }
        }
    }

    /** Called before the calling thread waits for a condition of a lock that it holds more than once. */
    static void holds(int count) {
        if (count > 1) {
            Stack s = STACK.get();
            synchronized (s) {
                s.holds = count;
            }
        }
    }

    static Stack of(Thread t) {
        Stack s = STACKS.get(t);
        return s == null ? new Stack() : s;
    }

    /** Whether the calling thread is in a service loop, and can be forked while it waits. */
    static boolean isServing() {
        Stack s = STACK.get();
        synchronized (s) {
            return !s.frames.isEmpty() && s.frames.get(0).isRoot();
        }
    }

    /**
     * Finds threads that are in a certain method of a certain object, or were when they waited last.
     *
     * @param matches applied to the frame and its object, which may be null
     */
    static List<Thread> in(BiPredicate<Frame, Object> matches) {
        Map<Thread, Stack> all;
        synchronized (STACKS) {
            all = new java.util.HashMap<>(STACKS);
        }
        List<Thread> found = new ArrayList<>();
        all.forEach((t, s) -> {
            if (!t.isAlive()) {
                return;
            }
            boolean now = false;
            for (Frame f : s.frames()) {
                now |= matches.test(f, f.self);
            }
            if (!now) {
                for (Visit v : s.last()) {
                    now |= matches.test(v.method, v.self.get());
                }
            }
            if (now) {
                found.add(t);
            }
        });
        return found;
    }
}
