package org.pilot;

import org.junit.BeforeClass;
import org.junit.Test;
import org.pilot.concurrency.LocalRegistry;
import org.pilot.concurrency.ThreadManager;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.StringReader;
import java.lang.ref.ReferenceQueue;
import java.lang.ref.WeakReference;
import java.nio.file.Files;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;

/**
 * Changes of a run to its copies have no effect on production, and related objects, such as a map
 * and its views, are also related in the run.
 */
@SuppressWarnings({"unchecked", "rawtypes"})
public class LibraryCopyTest {
    @BeforeClass
    public static void setUp() throws Exception {
        System.setProperty("pilot.trace.file", Files.createTempFile("pilot-trace", ".txt").toString());
        System.setProperty("pilot.shadow.dir", Files.createTempDirectory("shadow").toString());
        ThreadManager.setRegistry(new LocalRegistry());
    }

    private interface Body {
        void run() throws Exception;
    }

    private static void pilot(Body b) {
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
        assertEquals(STATUS.SUCCESS, s);
    }

    /** Like the first read of a field of type c. */
    private static <T> T read(T t, Class<?> c) {
        return (T) State.copy(t, c);
    }

    // ---- what a run consumes or writes ----

    @Test
    public void tokenizer() {
        StringTokenizer t = new StringTokenizer("a b c");
        t.nextToken();
        pilot(() -> {
            assertEquals("b", read(t, StringTokenizer.class).nextToken());
            assertEquals("c", read(t, StringTokenizer.class).nextToken());
        });
        assertEquals("b", t.nextToken());
    }

    @Test
    public void scanner() {
        Scanner s = new Scanner(new StringReader("a b c"));
        s.next();
        pilot(() -> {
            assertEquals("b", read(s, Scanner.class).next());
            assertEquals("c", read(s, Scanner.class).next());
        });
        assertEquals("b", s.next());
    }

    @Test
    public void iteratorsOfWrappers() {
        List<Integer> l = Arrays.asList(1, 2, 3);
        Iterator<Integer> i = Collections.unmodifiableList(l).iterator();
        Enumeration<Integer> e = Collections.enumeration(l);
        i.next();
        e.nextElement();
        pilot(() -> {
            Iterator<Integer> c = read(i, Iterator.class);
            assertEquals(2, (int) c.next());
            assertEquals(3, (int) c.next());
            assertFalse(c.hasNext());
            assertEquals(2, (int) read(e, Enumeration.class).nextElement());
        });
        assertEquals("a loop of production skips nothing", 2, (int) i.next());
        assertEquals(2, (int) e.nextElement());
    }

    @Test
    public void iteratorOverAStream() {
        Iterator<String> i = new BufferedReader(new StringReader("a\nb\nc")).lines().iterator();
        assertEquals("a", i.next());
        AtomicReference<Throwable> refused = new AtomicReference<>();
        STATUS s = PilotUtil.waitUntilPilotExecutionFinished(PilotUtil.start(() -> {
            try {
                Iterator<String> c = read(i, Iterator.class);
                assertEquals("b", c.next());
            } catch (Error e) {
                refused.set(e);
                throw e;
            }
        }));
        assertTrue("copied or refused", s == STATUS.SUCCESS || refused.get() != null);
        assertEquals("b", i.next());
    }

    @Test
    public void listIterator() {
        ListIterator<String> i = new ArrayList<>(Arrays.asList("a", "b", "c")).listIterator();
        i.next();
        i.next();
        pilot(() -> {
            ListIterator<String> c = read(i, ListIterator.class);
            assertEquals(2, c.nextIndex());
            assertEquals("b", c.previous());
            assertEquals("a", c.previous());
        });
        assertEquals("c", i.next());
    }

    @Test
    public void iteratorRemovesFromTheCollectionOfTheRun() {
        List<String> l = new ArrayList<>(Arrays.asList("a", "b", "c"));
        Map<String, List<String>> m = new HashMap<>();
        m.put("a", new ArrayList<>());
        Iterator<String> i = l.iterator();
        Iterator<Map.Entry<String, List<String>>> j = m.entrySet().iterator();
        pilot(() -> {
            Iterator<String> c = read(i, Iterator.class);
            c.next();
            c.remove();
            assertEquals(Arrays.asList("b", "c"), read(l, List.class));
            Map.Entry<String, List<String>> e = read(j, Iterator.class).next();
            e.getValue().add("x");
            e.setValue(null);
            assertTrue(read(m, Map.class).containsKey("a"));
            assertNull(read(m, Map.class).get("a"));
        });
        assertEquals(3, l.size());
        assertEquals("{a=[]}", m.toString());
    }

    @Test
    public void fileWriterAndReader() throws Exception {
        File f = File.createTempFile("copy", ".txt");
        FileWriter w = new FileWriter(f);
        w.write("production");
        pilot(() -> {
            FileWriter c = read(w, FileWriter.class);
            c.write(" and pilot");
            c.close();
        });
        assertEquals("", new String(Files.readAllBytes(f.toPath())));
        w.write("!");
        w.close();
        assertEquals("production!", new String(Files.readAllBytes(f.toPath())));

        FileReader r = new FileReader(f);
        assertEquals('p', r.read());
        pilot(() -> {
            FileReader c = read(r, FileReader.class);
            assertEquals('r', c.read());
            c.close();
        });
        assertEquals('r', r.read());
        r.close();
    }

    @Test
    public void referenceQueue() throws Exception {
        ReferenceQueue<Object> q = new ReferenceQueue<>();
        Object o = new Object();
        WeakReference<Object> r = new WeakReference<>(o, q);
        r.enqueue();
        pilot(() -> read(q, ReferenceQueue.class).poll());
        assertSame("production learns that the object is gone", r, q.remove(1000));
        assertNotNull(o);
    }

    // ---- objects inside others ----

    @Test
    public void containersOfOneObject() {
        Optional<List<String>> o = Optional.of(new ArrayList<>(Collections.singletonList("a")));
        Map.Entry<String, List<String>> e = new AbstractMap.SimpleImmutableEntry<>("k", new ArrayList<>());
        pilot(() -> {
            read(o, Optional.class).get().add("pilot");
            read(e, AbstractMap.SimpleImmutableEntry.class).getValue().add("pilot");
        });
        assertEquals("[a]", o.get().toString());
        assertEquals("[]", e.getValue().toString());
    }

    @Test
    public void defaultsOfProperties() {
        Properties defaults = new Properties();
        defaults.setProperty("a", "1");
        Properties p = new Properties(defaults);
        pilot(() -> {
            read(defaults, Properties.class).setProperty("a", "2");
            assertEquals("2", read(p, Properties.class).getProperty("a"));
        });
        assertEquals("1", p.getProperty("a"));
    }

    // ---- keys ----

    @Test
    public void keysThatAreComparedByIdentity() {
        AtomicInteger key = new AtomicInteger(1);
        List<Map<Object, String>> maps = Arrays.asList(new HashMap<>(), new LinkedHashMap<>(),
                new ConcurrentHashMap<>(), new IdentityHashMap<>(), new WeakHashMap<>(), new Hashtable<>());
        for (Map<Object, String> m : maps) {
            m.put(key, "v");
            pilot(() -> {
                AtomicInteger k = read(key, AtomicInteger.class);
                assertEquals(m.getClass().getName(), "v", read(m, Map.class).get(k));
                ((AtomicInteger) read(m, Map.class).keySet().iterator().next()).set(7);
            });
            assertEquals(m.getClass().getName(), 1, key.get());
            assertEquals("v", m.get(key));
        }
    }

    @Test
    public void collectionsAsKeys() {
        List<String> key = new ArrayList<>(Collections.singletonList("a"));
        Map<List<String>, String> m = new HashMap<>();
        m.put(key, "v");
        Map<Date, String> t = new TreeMap<>();
        t.put(new Date(5), "v");
        pilot(() -> {
            assertEquals("v", read(m, Map.class).get(Collections.singletonList("a")));
            read(m, Map.class).keySet().forEach(k -> ((List<String>) k).add("b"));
            read(t, Map.class).keySet().forEach(k -> ((Date) k).setTime(9));
        });
        assertEquals("v", m.get(Collections.singletonList("a")));
        assertEquals(5, t.keySet().iterator().next().getTime());
    }

    /** Copies are added to sets before their fields are complete, which must not affect the sets. */
    @Test
    public void elementsWithHashCodesOfTheirContent() {
        Set<LibraryValue> set = new HashSet<>();
        Set<Set<LibraryValue>> nested = new LinkedHashSet<>();
        Queue<LibraryValue> queue = new PriorityQueue<>();
        SortedSet<LibraryValue> sorted = new TreeSet<>();
        for (int i = 0; i < 20; i++) {
            LibraryValue v = new LibraryValue("v" + i);
            set.add(v);
            queue.add(v);
            sorted.add(v);
            nested.add(new HashSet<>(Collections.singleton(v)));
        }
        pilot(() -> {
            assertTrue(read(set, Set.class).contains(new LibraryValue("v3")));
            assertEquals(20, read(set, Set.class).size());
            assertEquals(new LibraryValue("v0"), read(queue, Queue.class).peek());
            assertEquals(20, read(queue, Queue.class).size());
            assertTrue(read(sorted, Set.class).contains(new LibraryValue("v7")));
            assertEquals(20, read(nested, Set.class).size());
            assertTrue(read(nested, Set.class).contains(Collections.singleton(new LibraryValue("v9"))));
        });
    }

    // ---- views and cycles ----

    @Test
    public void viewsShowTheCopy() {
        for (Map<String, Integer> m : Arrays.asList(new HashMap<String, Integer>(), new LinkedHashMap<String, Integer>(),
                new TreeMap<String, Integer>(), new ConcurrentHashMap<String, Integer>(),
                new ConcurrentSkipListMap<String, Integer>(), new Hashtable<String, Integer>())) {
            String name = m.getClass().getName();
            m.put("a", 1);
            Set<String> keys = m.keySet();
            Collection<Integer> values = m.values();
            Set<Map.Entry<String, Integer>> entries = m.entrySet();
            pilot(() -> {
                assertTrue(name, read(keys, Set.class).contains("a"));
                read(m, Map.class).put("b", 2);
                assertTrue(name, read(keys, Set.class).contains("b"));
                assertEquals(name, 2, read(values, Collection.class).size());
                assertEquals(name, 2, read(entries, Set.class).size());
                read(keys, Set.class).remove("a");
                assertFalse(name, read(m, Map.class).containsKey("a"));
            });
            assertEquals(name, "{a=1}", m.toString());
        }
    }

    @Test
    public void partsOfListsAndSortedMaps() {
        List<Integer> l = new ArrayList<>(Arrays.asList(1, 2, 3, 4));
        List<Integer> part = l.subList(1, 4).subList(1, 3);
        NavigableMap<Integer, String> m = new TreeMap<>();
        for (int i = 0; i < 5; i++) {
            m.put(i, "v" + i);
        }
        SortedMap<Integer, String> tail = m.tailMap(3);
        Map<Integer, String> down = m.descendingMap();
        pilot(() -> {
            assertEquals(Arrays.asList(3, 4), read(part, List.class));
            read(part, List.class).set(0, 9);
            assertEquals(Arrays.asList(1, 2, 9, 4), read(l, List.class));
            read(m, Map.class).put(7, "v7");
            assertEquals(3, read(tail, Map.class).size());
            read(tail, Map.class).clear();
            assertEquals(3, read(m, Map.class).size());
            assertEquals(2, (int) ((SortedMap<Integer, String>) read(down, Map.class)).firstKey());
        });
        assertEquals("[1, 2, 3, 4]", l.toString());
        assertEquals(5, m.size());
    }

    @Test
    public void cycles() {
        for (Map<String, Object> m : Arrays.asList(new ConcurrentHashMap<String, Object>(),
                new ConcurrentSkipListMap<String, Object>(), new HashMap<String, Object>(), new TreeMap<String, Object>())) {
            List<Object> children = new CopyOnWriteArrayList<>();
            Queue<Object> queue = new ConcurrentLinkedQueue<>();
            m.put("children", children);
            m.put("queue", queue);
            children.add(m);
            queue.add(m);
            pilot(() -> {
                Map<String, Object> c = read(m, Map.class);
                assertSame(c, ((List<?>) c.get("children")).get(0));
                assertSame(c, ((Queue<?>) c.get("queue")).peek());
                c.clear();
            });
            assertEquals(2, m.size());
        }
    }

    @Test
    public void longChains() {
        AtomicReference<Object> first = new AtomicReference<>();
        for (int i = 0; i < 100_000; i++) {
            first = new AtomicReference<>(first);
        }
        AtomicReference<Object> chain = first;
        List<Object> lists = new ArrayList<>();
        for (int i = 0; i < 100_000; i++) {
            lists = new ArrayList<>(Collections.singletonList(lists));
        }
        List<Object> nested = lists;
        pilot(() -> {
            assertNotSame(chain, read(chain, AtomicReference.class));
            assertNotSame(nested, read(nested, List.class));
        });
    }

    // ---- a field whose type the copy does not have ----

    /** Of a library in copied_types. */
    public static final class LibraryValue implements Comparable<LibraryValue> {
        private final String s;

        LibraryValue(String s) {
            this.s = s;
        }

        @Override
        public int hashCode() {
            return s.hashCode();
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof LibraryValue && ((LibraryValue) o).s.equals(s);
        }

        @Override
        public int compareTo(LibraryValue o) {
            return s.compareTo(o.s);
        }
    }

    @Test
    public void digestsAndSignatures() throws Exception {
        javax.crypto.Mac mac = javax.crypto.Mac.getInstance("HmacSHA256");
        mac.init(new javax.crypto.spec.SecretKeySpec(new byte[]{1, 2}, "HmacSHA256"));
        mac.update((byte) 1);
        byte[] expected = ((javax.crypto.Mac) mac.clone()).doFinal();
        pilot(() -> read(mac, javax.crypto.Mac.class).update((byte) 2));
        assertArrayEquals(expected, mac.doFinal());
    }
}
