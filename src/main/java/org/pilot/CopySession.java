package org.pilot;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.ConcurrentModificationException;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * One copy of an object with everything that it refers to. The objects become visible to the other
 * threads of the run together.
 *
 * Three steps, so that cycles, long chains and objects that refer to each other are no special case:
 * <ol>
 * <li>copy() creates an object without content and registers it;</li>
 * <li>its content is copied later, from a list of tasks and not by recursion;</li>
 * <li>sets, maps and priority queues get their elements at the end, because they need the hash codes
 * and the order of elements that are complete.</li>
 * </ol>
 */
final class CopySession {
    interface Task {
        void run() throws Exception;
    }

    /**
     * The session of the calling thread, which may need another copy while it computes the hash code of
     * a key.
     */
    private static final ThreadLocal<CopySession> ACTIVE = new ThreadLocal<>();

    private final Map<State.Id, Object> run;
    private final Map<State.Id, Object> originals;
    private final Map<State.Id, List<Object>> roots;
    private final Map<State.Id, Object> fresh = new HashMap<>();
    private final List<Object> made = new ArrayList<>();
    /** Copies that were made before for another object that contains the same objects. */
    private final List<Object> met = new ArrayList<>();
    private final ArrayDeque<Task> tasks = new ArrayDeque<>();
    private final List<Container> containers = new ArrayList<>();
    private final List<Task> last = new ArrayList<>();

    private CopySession(Map<State.Id, Object> run, Map<State.Id, Object> originals,
                        Map<State.Id, List<Object>> roots) {
        this.run = run;
        this.originals = originals;
        this.roots = roots;
    }

    /**
     * @param run       the copies that the run has made before; gets the new ones
     * @param originals the other way round
     * @param roots     for each copy, those o for which it was made or met
     */
    static Object copyGraph(Object o, Map<State.Id, Object> run, Map<State.Id, Object> originals,
                            Map<State.Id, List<Object>> roots) throws Exception {
        if (LibraryCopy.isImmutable(o)) {
            return o;
        }
        Object known = run.get(new State.Id(o));
        if (known != null) {
            return known;
        }
        // Only one thread of the run copies at a time, so that objects that refer to each other are
        // consistent.
        synchronized (run) {
            CopySession outer = ACTIVE.get();
            if (outer != null && outer.run == run) {
                return outer.copyRoot(o);
            }
            CopySession s = new CopySession(run, originals, roots);
            ACTIVE.set(s);
            try {
                Object copy = s.copyRoot(o);
                s.fresh.forEach((original, c) -> {
                    if (original.o != c) {
                        originals.put(new State.Id(c), original.o);
                    }
                });
                run.putAll(s.fresh);
                return copy;
            } finally {
                if (outer == null) {
                    ACTIVE.remove();
                } else {
                    ACTIVE.set(outer);
                }
            }
        }
    }

    /** Whether the calling thread is in the middle of a copy, which is repeated if this one fails. */
    static boolean isNested() {
        return ACTIVE.get() != null;
    }

    private Object copyRoot(Object o) throws Exception {
        int before = made.size();
        int seen = met.size();
        int containersBefore = containers.size();
        int lastBefore = last.size();
        Object copy = LibraryCopy.copy(o, this);
        for (Task t; (t = tasks.poll()) != null; ) {
            t.run();
        }
        fillContainers(containers.subList(containersBefore, containers.size()));
        List<Task> end = last.subList(lastBefore, last.size());
        for (Task t : end) {
            t.run();
        }
        end.clear();
        made.subList(before, made.size()).forEach(c -> addRoot(c, o));
        met.subList(seen, met.size()).forEach(c -> addRoot(c, o));
        return copy;
    }

    private void addRoot(Object copy, Object root) {
        roots.merge(new State.Id(copy), Collections.singletonList(root), (a, b) -> {
            for (Object r : a) {
                if (r == root) {
                    return a;
                }
            }
            List<Object> both = new ArrayList<>(a);
            both.add(root);
            return both;
        });
    }

    /** The copy of o, or null. */
    Object get(Object o) {
        State.Id id = new State.Id(o);
        Object c = fresh.get(id);
        if (c == null) {
            c = run.get(id);
            if (c != null) {
                met.add(c);
            }
        }
        return c;
    }

    <T> T put(Object o, T copy) {
        if (copy != o) {
            fresh.put(new State.Id(o), copy);
            made.add(copy);
        }
        fresh.put(new State.Id(copy), copy);
        return copy;
    }

    /** Copies the content of an object that is registered already. */
    void later(Task t) {
        tasks.add(t);
    }

    /** Runs the tasks that a call of copy() adds at once. */
    Object copyNow(Object o) throws Exception {
        int before = tasks.size();
        Object n = LibraryCopy.copy(o, this);
        for (int added = tasks.size() - before; added > 0; added--) {
            tasks.pollLast().run();
        }
        return n;
    }

    /** Called after all objects are complete. */
    void atEnd(Task t) {
        last.add(t);
    }

    // ---- sets, maps and priority queues ----

    private static final class Container {
        final Object target;
        final Object[] keys;
        /** Null for a collection. */
        final Object[] values;
        int[] hashes;

        Container(Object target, Object[] keys, Object[] values) {
            this.target = target;
            this.keys = keys;
            this.values = values;
        }

        /** @return whether the content was put in again because hash codes have changed */
        @SuppressWarnings({"unchecked", "rawtypes"})
        boolean fill() {
            int[] now = new int[keys.length];
            for (int i = 0; i < now.length; i++) {
                now[i] = keys[i] == null ? 0 : keys[i].hashCode();
            }
            if (java.util.Arrays.equals(now, hashes)) {
                return false;
            }
            if (values == null) {
                ((Collection) target).clear();
                ((Collection) target).addAll(java.util.Arrays.asList(keys));
            } else {
                ((Map) target).clear();
                for (int i = 0; i < keys.length; i++) {
                    ((Map) target).put(keys[i], values[i]);
                }
            }
            hashes = now;
            return true;
        }
    }

    /**
     * The target gets these elements at the end.
     *
     * @param values null for a collection
     */
    void fillAtEnd(Object target, Object[] keys, Object[] values) {
        containers.add(new Container(target, keys, values));
    }

    /**
     * The hash code of a set depends on its elements, which can be sets that are still empty. Inner sets
     * are found later, so they are filled first. If this order is wrong, the hash codes change in the
     * next round.
     */
    private static void fillContainers(List<Container> containers) {
        int rounds = Math.min(containers.size() + 1, 20);
        for (int round = 1; round <= rounds; round++) {
            boolean changed = false;
            for (int i = containers.size() - 1; i >= 0; i--) {
                try {
                    changed |= containers.get(i).fill();
                } catch (RuntimeException e) {
                    if (round == rounds) {
                        throw e;
                    }
                    changed = true;
                }
            }
            if (!changed) {
                break;
            }
        }
        containers.clear();
    }

    // ---- field by field ----

    private static final ClassValue<Field[]> FIELDS = new ClassValue<Field[]>() {
        @Override
        protected Field[] computeValue(Class<?> type) {
            List<Field> l = new ArrayList<>();
            for (Class<?> c = type; c != Object.class; c = c.getSuperclass()) {
                for (Field f : c.getDeclaredFields()) {
                    if (!Modifier.isStatic(f.getModifiers())) {
                        l.add(f);
                    }
                }
            }
            return l.toArray(new Field[0]);
        }
    };

    static Field[] fields(Class<?> c) {
        return FIELDS.get(c);
    }

    /** A copy of the same class whose fields are copies. */
    Object copyFields(Object o) throws Exception {
        Object n = put(o, LibraryCopy.UNSAFE.allocateInstance(o.getClass()));
        later(() -> {
            for (Field f : fields(o.getClass())) {
                copyField(o, n, f);
            }
        });
        return n;
    }

    void copyField(Object o, Object n, Field f) throws Exception {
        if (f.getName().equals("cellsBusy")) {
            return; // the spin lock of LongAdder and others; free in the copy
        }
        // Declared by an instrumented class: the shadow fields of the copy are created when they are used.
        if (f.getType().isPrimitive() || LibraryCopy.hasShadows(f.getDeclaringClass())) {
            copyRaw(o, n, f);
            return;
        }
        Object v = LibraryCopy.copyFieldValue(getRaw(o, f), f, this);
        if (v != null && !f.getType().isInstance(v)) {
            throw new State.NotIsolated(f.getDeclaringClass()); // copying this field would corrupt the object
        }
        set(n, f, v);
    }

    static Object getRaw(Object o, Field f) {
        return LibraryCopy.UNSAFE.getObjectVolatile(o, LibraryCopy.UNSAFE.objectFieldOffset(f));
    }

    static void set(Object o, Field f, Object value) {
        LibraryCopy.UNSAFE.putObject(o, LibraryCopy.UNSAFE.objectFieldOffset(f), value);
    }

    static void copyRaw(Object o, Object n, Field f) {
        sun.misc.Unsafe u = LibraryCopy.UNSAFE;
        long at = u.objectFieldOffset(f);
        Class<?> t = f.getType();
        if (t == int.class) {
            u.putInt(n, at, u.getIntVolatile(o, at));
        } else if (t == long.class) {
            u.putLong(n, at, u.getLongVolatile(o, at));
        } else if (t == double.class) {
            u.putDouble(n, at, u.getDoubleVolatile(o, at));
        } else if (t == float.class) {
            u.putFloat(n, at, u.getFloatVolatile(o, at));
        } else if (t == short.class) {
            u.putShort(n, at, u.getShortVolatile(o, at));
        } else if (t == char.class) {
            u.putChar(n, at, u.getCharVolatile(o, at));
        } else if (t == byte.class) {
            u.putByte(n, at, u.getByteVolatile(o, at));
        } else if (t == boolean.class) {
            u.putBoolean(n, at, u.getBooleanVolatile(o, at));
        } else {
            u.putObject(n, at, u.getObjectVolatile(o, at));
        }
    }

    /** The field of that name in the class of o or the nearest superclass, or null. */
    static Field field(Object o, String name) {
        for (Field f : fields(o.getClass())) {
            if (f.getName().equals(name)) {
                return f;
            }
        }
        return null;
    }

    static Object valueOf(Object o, String name) {
        Field f = field(o, name);
        return f == null ? null : getRaw(o, f);
    }

    static ConcurrentModificationException inUse() {
        return new ConcurrentModificationException("in use by production"); // the lookup is repeated
    }
}
