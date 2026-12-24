package org.pilot;

import org.junit.BeforeClass;
import org.junit.Test;
import org.pilot.concurrency.LocalRegistry;
import org.pilot.concurrency.ThreadManager;

import java.io.File;
import java.io.FileOutputStream;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.StandardOpenOption;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.*;

public class StateTest {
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

    @SuppressWarnings("unchecked")
    private static <T> T copy(T t) {
        T c = (T) State.copy(t);
        assertNotSame(t, c);
        assertSame("the class must not change, or casts fail", t.getClass(), c.getClass());
        assertSame("a second read must see the same copy", c, State.copy(t));
        assertSame(c, State.copy(c));
        return c;
    }

    @Test
    public void nestedCollectionsAndAliases() {
        Map<String, List<int[]>> map = new LinkedHashMap<>();
        List<int[]> list = new ArrayList<>(Collections.singletonList(new int[]{1}));
        map.put("a", list);
        pilot(() -> {
            copy(map).get("a").get(0)[0] = 2;
            copy(map).get("a").add(null);
            assertSame("aliases stay aliases", copy(map).get("a"), copy(list));
        });
        assertEquals(1, list.size());
        assertEquals(1, list.get(0)[0]);
    }

    @Test
    public void collectionClassesAreKept() {
        List<Object> originals = new ArrayList<>(Arrays.asList(
                new HashMap<>(Collections.singletonMap("k", "v")), new TreeMap<>(Collections.singletonMap("k", "v")),
                new ConcurrentHashMap<>(Collections.singletonMap("k", "v")),
                new ConcurrentSkipListMap<>(Collections.singletonMap("k", "v")),
                new IdentityHashMap<>(Collections.singletonMap("k", "v")),
                Collections.synchronizedMap(new HashMap<>(Collections.singletonMap("k", "v"))),
                Collections.unmodifiableMap(new HashMap<>(Collections.singletonMap("k", "v")))));
        List<Collection<String>> collections = new ArrayList<>(Arrays.asList(new ArrayList<>(), new LinkedList<>(),
                new HashSet<>(), new LinkedHashSet<>(), new TreeSet<>(), new ArrayDeque<>(), new PriorityQueue<>(),
                new Vector<>(), new CopyOnWriteArrayList<>(), new CopyOnWriteArraySet<>(),
                new ConcurrentLinkedQueue<>(), new ConcurrentLinkedDeque<>(), new LinkedBlockingQueue<>(9),
                new LinkedBlockingDeque<>(), new ArrayBlockingQueue<>(3), new PriorityBlockingQueue<>(),
                new ConcurrentSkipListSet<>(), ConcurrentHashMap.newKeySet(),
                Collections.newSetFromMap(new ConcurrentHashMap<>()),
                Collections.synchronizedList(new ArrayList<>()), Collections.synchronizedSet(new HashSet<>())));
        collections.forEach(c -> c.add("e"));
        pilot(() -> {
            for (Object o : originals) {
                assertEquals(1, ((Map<?, ?>) copy(o)).size());
            }
            for (Collection<String> c : collections) {
                Collection<String> n = copy(c);
                assertTrue(c.getClass().getName(), n.contains("e") && n.size() == 1);
                n.clear();
            }
            assertEquals(8, ((LinkedBlockingQueue<?>) copy(collections.get(12))).remainingCapacity() - 1);
        });
        collections.forEach(c -> assertEquals(c.getClass().getName(), 1, c.size()));
    }

    @Test
    public void copyWhileProductionModifies() throws Exception {
        Map<Integer, Integer> map = Collections.synchronizedMap(new HashMap<>());
        AtomicBoolean stop = new AtomicBoolean();
        Thread production = new Thread(() -> {
            for (int i = 0; !stop.get(); i++) {
                map.put(i % 1000, i);
                map.remove((i + 500) % 1000);
            }
        });
        production.start();
        try {
            for (int i = 0; i < 50; i++) {
                pilot(() -> copy(map).clear());
            }
        } finally {
            stop.set(true);
            production.join();
        }
    }

    @Test
    public void threadLocals() {
        ThreadLocal<List<String>> tl = ThreadLocal.withInitial(ArrayList::new);
        pilot(() -> {
            @SuppressWarnings("unchecked")
            ThreadLocal<List<String>> c = (ThreadLocal<List<String>>) State.copy(tl);
            c.get().add("x");
            assertEquals(1, c.get().size());
            assertEquals(0, tl.get().size());
        });
    }

    @Test
    public void openFilesOfProductionStayUntouched() throws Exception {
        File f = File.createTempFile("state", ".log");
        try (FileOutputStream out = new FileOutputStream(f);
             FileChannel ch = FileChannel.open(f.toPath(), StandardOpenOption.READ, StandardOpenOption.WRITE);
             FileLock lock = ch.lock()) {
            out.write(1);
            pilot(() -> {
                FileOutputStream mine = copy(out);
                mine.write(2);
                mine.close();
                FileLock l = (FileLock) State.copy(lock);
                assertTrue(l.isValid());
                l.release();
                assertFalse(l.isValid());
                ((FileChannel) State.copy(ch)).close();
            });
            assertTrue(lock.isValid());
            assertTrue(ch.isOpen());
            out.write(3);
        }
        assertArrayEquals(new byte[]{1, 3}, Files.readAllBytes(f.toPath()));
    }

    /** Objects with the same structure as the transaction log of Solr. */
    @Test
    public void streamsOverTheSameFile() throws Exception {
        File f = File.createTempFile("tlog", "");
        java.io.RandomAccessFile raf = new java.io.RandomAccessFile(f, "rw");
        FileChannel channel = raf.getChannel();
        java.io.OutputStream os = java.nio.channels.Channels.newOutputStream(channel);
        java.io.OutputStream buffered = new java.io.BufferedOutputStream(os);
        os.write("abc".getBytes());
        pilot(() -> {
            java.io.OutputStream b = copy(buffered);
            b.write("pilot".getBytes());
            b.flush();
            assertEquals("the copies share position and content", 8, ((FileChannel) State.copy(channel)).position());
            assertEquals(8, copy(raf).length());
        });
        os.write("d".getBytes());
        raf.close();
        assertEquals("abcd", new String(Files.readAllBytes(f.toPath())));
        pilot(() -> assertSame("a closed file is closed for everybody", raf, State.copy(raf)));
    }
}
