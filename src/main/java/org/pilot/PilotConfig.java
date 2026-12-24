package org.pilot;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;

/**
 * Deployment settings of the runtime. A key is looked up as a system property first, then in the
 * file named by -Dpilot.conf (or the PILOT_CONF environment variable), then the default is used.
 */
public final class PilotConfig {
    private static final Properties FILE = load();

    private PilotConfig() {
    }

    private static Properties load() {
        Properties p = new Properties();
        String file = System.getProperty("pilot.conf", System.getenv("PILOT_CONF"));
        if (file != null && !file.isEmpty()) {
            try (InputStream in = Files.newInputStream(Paths.get(file))) {
                p.load(in);
            } catch (IOException e) {
                throw new IllegalStateException("Cannot read the pilot configuration " + file, e);
            }
        }
        return p;
    }

    public static String get(String key, String defaultValue) {
        String v = System.getProperty(key, FILE.getProperty(key));
        return v == null || v.trim().isEmpty() ? defaultValue : v.trim();
    }

    public static long getLong(String key, long defaultValue) {
        return Long.parseLong(get(key, String.valueOf(defaultValue)));
    }

    /** ZooKeeper that holds the status registry. */
    public static String zkConnect() {
        return get("pilot.zk.connect", "localhost:2181");
    }

    public static Path shadowDir() {
        return Paths.get(get("pilot.shadow.dir",
                System.getProperty("java.io.tmpdir") + "/pilot-shadow")).toAbsolutePath().normalize();
    }

    /** How long the runtime tries to reconnect to ZooKeeper before an operation fails. */
    public static long zkRetryMillis() {
        return getLong("pilot.zk.retry.ms", 30_000);
    }

    /** How long a process may be missing in ZooKeeper before it counts as crashed. */
    public static long processGraceMillis() {
        return getLong("pilot.process.grace.ms", 5_000);
    }

    public static String traceFile() {
        return get("pilot.trace.file", System.getProperty("java.io.tmpdir") + "/pilot-trace.txt");
    }

    /** Hosts whose trace files form one execution tree. */
    public static List<String> servers() {
        List<String> servers = new ArrayList<>();
        for (String s : get("pilot.servers", "localhost").split("[,\\s]+")) {
            if (!s.isEmpty()) {
                servers.add(s);
            }
        }
        return servers;
    }

    public static long timeoutMillis() {
        return getLong("pilot.timeout.ms", 300_000);
    }

    /** How long a run goes on after its first error, to collect related ones. */
    public static long errorGraceMillis() {
        return getLong("pilot.error.grace.ms", 3_000);
    }

    /** Maximum delay of a scheduled task for which a run waits. */
    public static long scheduleWaitMillis() {
        return getLong("pilot.schedule.wait.ms", 2_000);
    }

    /** A run does not wait for a thread that sleeps longer than this at a time. */
    public static long idleSleepMillis() {
        return getLong("pilot.idle.sleep.ms", 30_000);
    }

    /** A service thread that waits longer than this in a called method counts as idle. */
    public static long idleWaitMillis() {
        return getLong("pilot.idle.wait.ms", 10_000);
    }

    /** How long a run waits for a busy service thread to return to the loop for which it received work. */
    public static long handoffWaitMillis() {
        return getLong("pilot.handoff.wait.ms", 2_000);
    }

    public static int maxThreads() {
        return (int) getLong("pilot.max.threads", 100);
    }

    /**
     * How often a function may occur in the chain of functions that started a phantom thread, see
     * SpawnChain.
     */
    public static int maxSpawnRepeats() {
        return (int) getLong("pilot.max.spawn.repeats", 10);
    }

    /** Whether production reuses results and files of pilot runs, see {@link PilotCache} and ReusedFile. */
    public static boolean cacheEnabled() {
        return Boolean.parseBoolean(get("pilot.cache", "true"));
    }

    public static Path cacheDir() {
        return Paths.get(get("pilot.cache.dir",
                System.getProperty("java.io.tmpdir") + "/pilot-cache")).toAbsolutePath().normalize();
    }

    public static long cacheMaxAgeMillis() {
        return getLong("pilot.cache.max.age.ms", 24 * 3_600_000L);
    }

    /** Recording stops when less disk space than this is left. */
    public static long cacheMinFreeBytes() {
        return getLong("pilot.cache.min.free.bytes", 5L << 30);
    }
}
