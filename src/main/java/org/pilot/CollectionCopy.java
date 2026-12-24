package org.pilot;

import org.pilot.concurrency.QueueWaiters;

import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.util.*;
import java.util.concurrent.*;

/**
 * Copies of the collections of the Java library, their views, wrappers and iterators. The copy of a
 * view shows the copy of its collection, and the copy of an iterator removes elements from there.
 */
@SuppressWarnings({"unchecked", "rawtypes"})
final class CollectionCopy {
    private static final String WRAPPER = "java.util.Collections$";

    private CollectionCopy() {
    }

    /** The class of the Java library that c is or extends and that holds the elements, or null. */
    private static Class<?> baseOf(Class<?> c) {
        while (!c.getName().startsWith("java.")) {
            c = c.getSuperclass();
        }
        return c == Object.class || Modifier.isAbstract(c.getModifiers()) ? null : c;
    }

    static Object copy(Object o, Class<?> c, CopySession s) throws Exception {
        Class<?> base = baseOf(c);
        if (base == null) {
            return LibraryCopy.copyByKind(o, c, s); // a class with an implementation of its own
        }
        String name = c.getName();
        if (name.startsWith(WRAPPER)) {
            return name.startsWith("Empty", WRAPPER.length()) ? o
                    : name.startsWith("Synchronized", WRAPPER.length()) ? copySynchronized(o, s) : s.copyFields(o);
        }
        if (o instanceof HashSet || o instanceof TreeSet || o instanceof ConcurrentSkipListSet
                || o instanceof CopyOnWriteArraySet) {
            return s.copyFields(o); // the elements are in a collection of another type
        }
        if (base == ConcurrentHashMap.class) {
            return copyConcurrentHashMap((ConcurrentHashMap) o, c, s);
        }
        if (c == ConcurrentSkipListMap.class) {
            return copyMap((Map) o, new ConcurrentSkipListMap<>(((SortedMap) o).comparator()), s);
        }
        if (c == WeakHashMap.class) {
            return copyMap((Map) o, new WeakHashMap<>(), s);
        }
        if (o instanceof BlockingQueue || c == ConcurrentLinkedQueue.class || c == ConcurrentLinkedDeque.class
                || c == PriorityQueue.class) {
            return copyQueue((Collection) o, newQueue((Collection) o, c), s);
        }
        if (o instanceof Cloneable) { // HashMap, ArrayList and so on, and their subclasses
            return copyClone(o, s);
        }
        if (c == base && (c.isMemberClass() || c.isAnonymousClass() || name.endsWith("SubList"))) {
            return copyView(o, s);
        }
        throw new State.NotIsolated(c);
    }

    // ---- collections ----

    /**
     * The clone has the class and the settings of the original. It is made while the original is not
     * changed.
     */
    private static Object copyClone(Object o, CopySession s) throws Exception {
        Object n = LibraryCopy.publicClone(o);
        Object known = s.get(o);
        if (known != null) {
            return known; // the computation of a hash code has already copied this collection
        }
        s.put(o, n);
        if (n instanceof Properties) {
            Field defaults = CopySession.field(n, "defaults");
            CopySession.set(n, defaults, LibraryCopy.copy(CopySession.getRaw(n, defaults), s));
        }
        s.later(() -> {
            if (n instanceof Map) {
                replaceEntries((Map) n, s);
            } else if (n instanceof List) {
                replaceElements((List) n, s);
            } else {
                Object[] elements = ((Collection) n).toArray();
                if (copyAll(elements, s)) {
                    s.fillAtEnd(n, elements, null);
                }
            }
        });
        return n;
    }

    private static void replaceElements(List<Object> n, CopySession s) throws Exception {
        Object[] elements = n.toArray();
        Object[] copies = elements.clone();
        if (!copyAll(copies, s)) {
            return;
        }
        if (n instanceof CopyOnWriteArrayList) {
            n.clear();
            n.addAll(Arrays.asList(copies));
            return;
        }
        ListIterator<Object> i = n.listIterator();
        for (Object e : copies) {
            if (i.next() != e) {
                i.set(e);
            }
        }
    }

    private static void replaceEntries(Map<Object, Object> n, CopySession s) throws Exception {
        Object[][] entries = entriesOf(n);
        boolean newKeys = copyAll(entries[0], s);
        if (newKeys) {
            copyAll(entries[1], s);
            s.fillAtEnd(n, entries[0], entries[1]);
            return;
        }
        for (Map.Entry<Object, Object> e : n.entrySet()) {
            Object v = LibraryCopy.copy(e.getValue(), s);
            if (v != e.getValue()) {
                e.setValue(v);
            }
        }
    }

    /** @return whether an element was replaced by its copy */
    private static boolean copyAll(Object[] a, CopySession s) throws Exception {
        boolean changed = false;
        for (int i = 0; i < a.length; i++) {
            Object v = LibraryCopy.copy(a[i], s);
            changed |= v != a[i];
            a[i] = v;
        }
        return changed;
    }

    private static Object[][] entriesOf(Map<?, ?> m) {
        List<Object> keys = new ArrayList<>(m.size());
        List<Object> values = new ArrayList<>(m.size());
        for (Map.Entry<?, ?> e : m.entrySet()) {
            Object v = e.getValue();
            if (v != null || !(m instanceof ConcurrentMap)) {
                keys.add(e.getKey());
                values.add(v);
            }
        }
        return new Object[][]{keys.toArray(), values.toArray()};
    }

    /** Whether hash codes and order of these objects are available before the copy is complete. */
    private static boolean areImmutable(Object[] a) {
        for (Object o : a) {
            if (o != null && !LibraryCopy.isImmutable(o)) {
                return false;
            }
        }
        return true;
    }

    private static Object copyMap(Map<Object, Object> o, Map<Object, Object> n, CopySession s) {
        s.put(o, n);
        s.later(() -> {
            Object[][] entries = entriesOf(o);
            copyAll(entries[0], s);
            copyAll(entries[1], s);
            if (!areImmutable(entries[0])) {
                s.fillAtEnd(n, entries[0], entries[1]);
                return;
            }
            for (int i = 0; i < entries[0].length; i++) {
                n.put(entries[0][i], entries[1][i]);
            }
        });
        return n;
    }

    /** Also of a subclass: with all fields 0 or null, it is empty. */
    private static Object copyConcurrentHashMap(ConcurrentHashMap o, Class<?> c, CopySession s) throws Exception {
        if (c == ConcurrentHashMap.class) {
            return copyMap(o, new ConcurrentHashMap<>(), s);
        }
        Map n = (Map) LibraryCopy.UNSAFE.allocateInstance(c);
        for (Field f : CopySession.fields(c)) {
            if (f.getDeclaringClass() != ConcurrentHashMap.class && f.getDeclaringClass() != AbstractMap.class) {
                CopySession.copyRaw(o, n, f);
            }
        }
        return copyMap(o, n, s);
    }

    private static Object copyQueue(Collection<Object> o, Collection<Object> n, CopySession s) {
        s.put(o, n);
        s.later(() -> {
            Object[] elements = o.toArray();
            copyAll(elements, s);
            boolean sorted = n instanceof PriorityQueue || n instanceof PriorityBlockingQueue || n instanceof DelayQueue;
            if (sorted && !areImmutable(elements)) {
                s.fillAtEnd(n, elements, null);
            } else {
                n.addAll(Arrays.asList(elements));
            }
            if (o instanceof BlockingQueue) {
                QueueWaiters.copied(o, n);
            }
        });
        return n;
    }

    private static Collection<Object> newQueue(Collection q, Class<?> c) {
        if (c == LinkedBlockingQueue.class || c == LinkedBlockingDeque.class || c == ArrayBlockingQueue.class) {
            int capacity = (int) Math.max(1, Math.min(Integer.MAX_VALUE,
                    (long) q.size() + ((BlockingQueue) q).remainingCapacity()));
            return c == LinkedBlockingQueue.class ? new LinkedBlockingQueue<>(capacity)
                    : c == LinkedBlockingDeque.class ? new LinkedBlockingDeque<>(capacity)
                    : new ArrayBlockingQueue<>(capacity);
        }
        if (c == PriorityBlockingQueue.class) {
            return new PriorityBlockingQueue<>(11, ((PriorityBlockingQueue) q).comparator());
        }
        if (c == PriorityQueue.class) {
            return new PriorityQueue<>(11, ((PriorityQueue) q).comparator());
        }
        if (c == SynchronousQueue.class) {
            return new SynchronousQueue<>();
        }
        if (c == LinkedTransferQueue.class) {
            return new LinkedTransferQueue<>();
        }
        if (c == DelayQueue.class) {
            return (Collection) new DelayQueue<>();
        }
        if (c == ConcurrentLinkedQueue.class) {
            return new ConcurrentLinkedQueue<>();
        }
        if (c == ConcurrentLinkedDeque.class) {
            return new ConcurrentLinkedDeque<>();
        }
        throw new State.NotIsolated(c);
    }

    // ---- views and wrappers ----

    /** Synchronized wrappers are protected by a monitor, which is held only while the elements are read. */
    private static Object copySynchronized(Object o, CopySession s) throws Exception {
        Object n = s.put(o, LibraryCopy.UNSAFE.allocateInstance(o.getClass()));
        s.later(() -> {
            synchronized (CopySession.valueOf(o, "mutex")) {
                for (String inner : new String[]{"c", "m"}) {
                    Object v = CopySession.valueOf(o, inner);
                    if (v != null && s.get(v) == null) {
                        s.copyNow(v);
                    }
                }
            }
            for (Field f : CopySession.fields(o.getClass())) {
                s.copyField(o, n, f);
            }
        });
        return n;
    }

    /** Views such as the keys of a map, or a part of a list. */
    private static Object copyView(Object o, CopySession s) throws Exception {
        Object n = s.copyFields(o);
        if (o instanceof List) {
            s.atEnd(() -> {
                Field f = CopySession.field(n, "modCount");
                f.setAccessible(true);
                f.setInt(n, changesOf(n));
            });
        }
        return n;
    }

    /** The modification count of a list, which has to be the same in its sublists and iterators. */
    private static int changesOf(Object list) throws Exception {
        for (Object whole = list; whole != null; ) {
            list = whole;
            whole = !list.getClass().getName().endsWith("SubList") ? null
                    : CopySession.field(list, "l") != null ? CopySession.valueOf(list, "l")
                    : CopySession.valueOf(list, "this$0");
        }
        Field f = CopySession.field(list, "modCount");
        f.setAccessible(true);
        return f.getInt(list);
    }

    // ---- iterators ----

    /**
     * Copies an iterator, for example the variable of a loop in which a thread is forked. The position
     * of the original does not change.
     */
    static Object copyIterator(Object o, Class<?> c, CopySession s) throws Exception {
        if (!c.getName().startsWith("java.util.")) {
            throw new State.NotIsolated(c);
        }
        for (Field f : CopySession.fields(c)) {
            if (Iterator.class.isAssignableFrom(f.getType()) || Enumeration.class.isAssignableFrom(f.getType())) {
                return isOfCollection(o, c) ? s.copyFields(o) : unknown(c); // around another one
            }
        }
        Object of = collectionOf(o, c);
        if (of == null && !c.getName().startsWith("java.util.concurrent.CopyOnWrite")) {
            return unknown(c);
        }
        if (of instanceof LinkedList) {
            return copyListIterator(o, (List) of, s);
        }
        if (of == null || of instanceof List) {
            Object n = s.copyFields(o); // copies the position
            Field expected = CopySession.field(n, "expectedModCount");
            if (expected != null) {
                expected.setAccessible(true);
                s.atEnd(() -> expected.setInt(n, changesOf(collectionOf(n, c))));
            }
            return n;
        }
        return copyRest(o, c, of, s);
    }

    private static Object unknown(Class<?> c) {
        throw new State.NotIsolated(c); // for example the iterator of a stream, which would be consumed
    }

    private static boolean isOfCollection(Object o, Class<?> c) {
        return c.getName().startsWith(WRAPPER) || collectionOf(o, c) != null;
    }

    private static Object collectionOf(Object iterator, Class<?> c) {
        for (Field f : CopySession.fields(c)) {
            if (f.getName().startsWith("this$") || f.getName().equals("map")) {
                Object v = CopySession.getRaw(iterator, f);
                if (v instanceof Collection || v instanceof Map) {
                    return v;
                }
            }
        }
        return null;
    }

    private static Object copyListIterator(Object o, List<Object> of, CopySession s) throws Exception {
        Field next = CopySession.field(o, "nextIndex");
        next.setAccessible(true);
        int index = next.getInt(o);
        boolean returned = CopySession.valueOf(o, "lastReturned") != null;
        Object n = s.put(o, LibraryCopy.UNSAFE.allocateInstance(o.getClass()));
        Object list = LibraryCopy.copy(of, s);
        s.atEnd(() -> {
            ListIterator<?> i = ((List<?>) list).listIterator(returned && index > 0 ? index - 1 : index);
            if (returned && index > 0) {
                i.next();
            }
            for (Field f : CopySession.fields(o.getClass())) {
                CopySession.copyRaw(i, n, f);
            }
        });
        return n;
    }

    /**
     * Copies the remaining elements. The order can be different in the copy of a hash map, so the
     * position is not used.
     */
    private static Object copyRest(Object o, Class<?> c, Object of, CopySession s) throws Exception {
        Object twin = LibraryCopy.UNSAFE.allocateInstance(c);
        for (Field f : CopySession.fields(c)) {
            if (!f.getName().equals("spare")) { // changed by the iterators of ConcurrentHashMap
                CopySession.copyRaw(o, twin, f);
            }
        }
        List<Object> rest = new ArrayList<>();
        if (twin instanceof Iterator) {
            ((Iterator<?>) twin).forEachRemaining(rest::add);
        } else {
            while (((Enumeration<?>) twin).hasMoreElements()) {
                rest.add(((Enumeration<?>) twin).nextElement());
            }
        }
        Object n = LibraryCopy.copy(of, s);
        boolean entries = of instanceof Map && !rest.isEmpty() && rest.get(0) instanceof Map.Entry
                && !((Map<?, ?>) of).containsKey(rest.get(0)) && !((Map<?, ?>) of).containsValue(rest.get(0));
        Object[] left = new Object[rest.size()];
        Object[] values = new Object[rest.size()];
        for (int i = 0; i < left.length; i++) {
            Object e = rest.get(i);
            left[i] = LibraryCopy.copy(entries ? ((Map.Entry<?, ?>) e).getKey() : e, s);
            values[i] = entries ? LibraryCopy.copy(((Map.Entry<?, ?>) e).getValue(), s) : null;
        }
        Rest r = s.put(o, new Rest(n instanceof Collection ? (Collection<?>) n : entries ? ((Map<?, ?>) n).entrySet()
                : c.getSimpleName().contains("Value") ? ((Map<?, ?>) n).values() : ((Map<?, ?>) n).keySet(), left));
        if (entries) {
            s.atEnd(() -> {
                Map<Object, Object> live = new IdentityHashMap<>(); // entries whose setValue() changes the map
                for (Map.Entry<?, ?> e : ((Map<?, ?>) n).entrySet()) {
                    live.put(e.getKey(), of instanceof IdentityHashMap || of instanceof EnumMap
                            ? new AbstractMap.SimpleEntry<>(e) : e); // the iterators of these maps reuse the entry
                }
                for (int i = 0; i < left.length; i++) {
                    Object e = live.get(left[i]);
                    left[i] = e != null ? e : new AbstractMap.SimpleEntry<>(left[i], values[i]);
                }
            });
        }
        return r;
    }

    private static final class Rest implements Iterator<Object>, Enumeration<Object> {
        private final Collection<?> of;
        private final Object[] left;
        private int next;

        Rest(Collection<?> of, Object[] left) {
            this.of = of;
            this.left = left;
        }

        @Override
        public boolean hasNext() {
            return next < left.length;
        }

        @Override
        public Object next() {
            if (next == left.length) {
                throw new NoSuchElementException();
            }
            return left[next++];
        }

        @Override
        public void remove() {
            if (next == 0) {
                throw new IllegalStateException();
            }
            of.remove(left[next - 1]);
        }

        @Override
        public boolean hasMoreElements() {
            return hasNext();
        }

        @Override
        public Object nextElement() {
            return next();
        }
    }
}
