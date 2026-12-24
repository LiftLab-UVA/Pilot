package org.pilot;

import org.pilot.concurrency.ThreadManager;
import org.pilot.trace.Recording;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayOutputStream;
import java.io.FileInputStream;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.ObjectStreamClass;
import java.io.OutputStream;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Results of pilot runs that the real recovery reuses (paper 4.6): transferred data and the values
 * of expensive functions, together with their other effects, see {@link CallResult}. The engine
 * inserts the calls into the methods listed as reusable_results.
 *
 * A pilot run always executes the method itself and records the result. The key of an entry
 * consists of the inputs that determine the result, such as the checksum that the sender has
 * announced. Production uses its current inputs for the lookup, so entries with outdated inputs are
 * not found. An entry is used once: if a recorded transfer is incomplete or damaged, the retry of
 * the target system executes the real transfer.
 *
 * Entries are stored as files, because the process may be restarted between the two runs.
 */
public final class PilotCache {
    private static final Logger LOG = LoggerFactory.getLogger(PilotCache.class);
    private static final String PART = ".part";
    private static final long SPACE_CHECK_BYTES = 64L << 20;
    private static final Set<Class<?>> NOT_MAPS = ConcurrentHashMap.newKeySet();
    private static final AtomicInteger LAST_RUN = new AtomicInteger(-1);
    /** Per run: results of methods that write a file. They are stored if the run succeeds. */
    private static final Map<Integer, Map<String, CallResult>> FILES = new ConcurrentHashMap<>();

    private PilotCache() {
    }

    // ---- keys ----

    /** One entry of a map that is an input; null if it does not exist. */
    public static Object part(Object map, String key) {
        if (map != null && !(map instanceof Map)) {
            if (NOT_MAPS.add(map.getClass())) {
                LOG.warn("reusable_results: {} has no entry {}, so nothing is reused", map.getClass(), key);
            }
            return null;
        }
        return map == null ? null : ((Map<?, ?>) map).get(key);
    }

    /** @return null if the result must not be reused, because an input is unknown */
    public static String key(String method, Object[] inputs) {
        if (!PilotConfig.cacheEnabled()) {
            return null;
        }
        for (Object o : inputs) {
            if (o == null) {
                return null;
            }
        }
        try {
            MessageDigest sha = MessageDigest.getInstance("SHA-256");
            sha.update(method.getBytes("UTF-8"));
            sha.update((byte) 0);
            StringBuilder s = new StringBuilder();
            for (byte b : sha.digest(serialize(inputs))) {
                s.append(String.format("%02x", b));
            }
            return s.toString();
        } catch (IOException e) {
            LOG.warn("Results of {} cannot be reused, an input is not serializable: {}", method, e.toString());
            return null;
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }

    // ---- streams ----

    /**
     * Production: the data that a pilot run has read from the stream with the same inputs, or null.
     *
     * @param step the name of the method in the execution tree
     */
    public static InputStream open(String key, String step) {
        FileInputStream in = take(key);
        if (in == null) {
            return null;
        }
        try {
            LOG.info("Reusing {} bytes that a pilot run has transferred", in.getChannel().size());
        } catch (IOException e) {
            LOG.info("Cannot reuse a result of a pilot run: {}", e.toString());
            return null;
        }
        Recording.reused(step);
        return in;
    }

    /** Opens an entry and removes it, so that it is used once. Null if there is none. */
    private static FileInputStream take(String key) {
        if (key == null || PilotUtil.isDryRun()) {
            return null;
        }
        Path entry = PilotConfig.cacheDir().resolve(key);
        if (!Files.exists(entry)) {
            return null;
        }
        Path mine = PilotConfig.cacheDir().resolve(key + "." + UUID.randomUUID() + PART);
        try {
            Files.move(entry, mine, StandardCopyOption.ATOMIC_MOVE);
            try {
                return new FileInputStream(mine.toFile());
            } finally {
                Files.delete(mine); // the open file stays readable until it is closed
            }
        } catch (IOException e) {
            LOG.info("Cannot reuse a result of a pilot run: {}", e.toString());
            return null;
        }
    }

    /** Pilot runs: records the data that the caller reads. In production, returns the stream itself. */
    public static InputStream record(String key, InputStream in) {
        if (key == null || in == null || !PilotUtil.isDryRun()) {
            return in;
        }
        expire();
        try {
            return new Recorder(key, in);
        } catch (IOException e) {
            LOG.warn("Cannot record a result for reuse: {}", e.toString());
            return in;
        }
    }

    /** Copies the data to a file, which becomes an entry when the reader closes the stream. */
    private static final class Recorder extends FilterInputStream {
        private final Path entry;
        private final Path part;
        private OutputStream copy;
        private long untilSpaceCheck = SPACE_CHECK_BYTES;

        Recorder(String key, InputStream in) throws IOException {
            super(in);
            entry = PilotConfig.cacheDir().resolve(key);
            part = newPart(key);
            copy = Files.newOutputStream(part);
        }

        private synchronized void copied(byte[] b, int off, int n) {
            if (copy == null || n <= 0) {
                return;
            }
            try {
                copy.write(b, off, n);
                untilSpaceCheck -= n;
                if (untilSpaceCheck < 0) {
                    untilSpaceCheck = SPACE_CHECK_BYTES;
                    if (Files.getFileStore(part).getUsableSpace() < PilotConfig.cacheMinFreeBytes()) {
                        throw new IOException("the disk is almost full");
                    }
                }
            } catch (IOException e) { // an error here must not fail the pilot run
                LOG.warn("Stopped recording a result for reuse: {}", e.toString());
                discard();
            }
        }

        private synchronized void discard() {
            finish(false);
        }

        private synchronized void finish(boolean keep) {
            if (copy == null) {
                return;
            }
            OutputStream c = copy;
            copy = null;
            try {
                try {
                    c.close();
                    if (keep) {
                        Files.move(part, entry, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                    }
                } finally {
                    Files.deleteIfExists(part);
                }
            } catch (IOException e) {
                LOG.warn("Cannot keep a result for reuse: {}", e.toString());
            }
        }

        @Override
        public int read() throws IOException {
            byte[] b = new byte[1];
            int n = read(b, 0, 1);
            return n < 0 ? -1 : b[0] & 0xff;
        }

        @Override
        public int read(byte[] b, int off, int len) throws IOException {
            int n;
            try {
                n = in.read(b, off, len);
            } catch (IOException | RuntimeException e) {
                discard();
                throw e;
            }
            copied(b, off, n);
            return n;
        }

        @Override
        public long skip(long n) throws IOException {
            byte[] b = new byte[(int) Math.max(0, Math.min(n, 8192))];
            return Math.max(0, read(b, 0, b.length)); // skipped bytes are part of the copy
        }

        @Override
        public boolean markSupported() {
            return false;
        }

        @Override
        public void close() throws IOException {
            try {
                super.close();
            } finally {
                finish(!Thread.currentThread().isInterrupted());
            }
        }
    }

    // ---- values ----

    /**
     * Production: applies the effects that a method had in a pilot run with the same inputs.
     *
     * @return the value that the method returned, or null if it has to be executed
     */
    public static Object lookup(String key, String step, Object self) {
        try (InputStream in = take(key)) {
            if (in == null) {
                return null;
            }
            CallResult r = (CallResult) new Reader(in).readObject();
            if (!r.apply(self)) {
                return null;
            }
            Recording.reused(step);
            return r.value;
        } catch (IOException | ClassNotFoundException | RuntimeException e) {
            LOG.info("Cannot reuse a result of a pilot run: {}", e.toString());
            return null;
        }
    }

    /** Pilot runs: called before the method. self is its object, or null for a static method. */
    public static CallResult start(String key, Object self) {
        return key == null || !PilotUtil.isDryRun() ? null : new CallResult(self);
    }

    /** Pilot runs: keeps a copy of the value and of the other effects of the method. */
    public static void store(String key, CallResult r, Object value) {
        if (r == null || value == null || !r.finish(value)) {
            return;
        }
        if (r.hasFile()) {
            FILES.computeIfAbsent(PilotUtil.getPilotID(), k -> new ConcurrentHashMap<>()).put(key, r);
        } else {
            write(key, r);
        }
    }

    static {
        ThreadManager.onCleanup(run -> {
            Map<String, CallResult> results = FILES.get(run);
            if (results != null && succeeded(run)) {
                CallResult.complete(results.values());
                results.forEach((key, r) -> {
                    if (r.isComplete()) {
                        write(key, r);
                    }
                });
            }
            FILES.remove(run);
        });
    }

    private static boolean succeeded(int run) {
        try {
            return ThreadManager.registry().result(run).status == STATUS.SUCCESS;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        } catch (Exception e) {
            LOG.info("The results of pilot run {} are not reused: {}", run, e.toString());
            return false;
        }
    }

    private static void write(String key, CallResult r) {
        expire();
        try {
            Path part = newPart(key);
            try {
                Files.write(part, serialize(r));
                Files.move(part, PilotConfig.cacheDir().resolve(key),
                        StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            } finally {
                Files.deleteIfExists(part);
            }
        } catch (IOException e) {
            LOG.warn("Cannot keep a result for reuse: {}", e.toString());
        }
    }

    private static byte[] serialize(Object o) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(o);
        }
        return bytes.toByteArray();
    }

    /** Finds the classes of the target system, which may have a separate class loader. */
    private static final class Reader extends ObjectInputStream {
        Reader(InputStream in) throws IOException {
            super(in);
        }

        @Override
        protected Class<?> resolveClass(ObjectStreamClass c) throws IOException, ClassNotFoundException {
            ClassLoader context = Thread.currentThread().getContextClassLoader();
            try {
                return Class.forName(c.getName(), false, context);
            } catch (ClassNotFoundException e) {
                return super.resolveClass(c);
            }
        }
    }

    // ---- files ----

    private static Path newPart(String key) throws IOException {
        Files.createDirectories(PilotConfig.cacheDir());
        return PilotConfig.cacheDir().resolve(key + "." + UUID.randomUUID() + PART);
    }

    /** Once per run: deletes entries that have not been used for a long time. */
    private static void expire() {
        int run = PilotUtil.getPilotID();
        if (LAST_RUN.getAndSet(run) == run || !Files.isDirectory(PilotConfig.cacheDir())) {
            return;
        }
        long oldest = System.currentTimeMillis() - PilotConfig.cacheMaxAgeMillis();
        try (DirectoryStream<Path> files = Files.newDirectoryStream(PilotConfig.cacheDir())) {
            for (Path p : files) {
                if (Files.getLastModifiedTime(p).toMillis() < oldest) {
                    Files.deleteIfExists(p);
                }
            }
        } catch (IOException e) {
            LOG.info("Cannot clean {}: {}", PilotConfig.cacheDir(), e.toString());
        }
    }
}
