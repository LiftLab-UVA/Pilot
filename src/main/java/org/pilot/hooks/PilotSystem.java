package org.pilot.hooks;

import org.pilot.PilotUtil;
import org.pilot.State;
import org.pilot.concurrency.PilotAbortedError;

import java.util.Properties;

/**
 * Replacements for calls that would end the process, which a pilot run reports as an error instead,
 * and for the system properties, of which a run has a copy.
 */
public final class PilotSystem {
    private PilotSystem() {
    }

    private static void stop(String call) {
        PilotUtil.error(new IllegalStateException("the recovery code calls " + call));
        throw new PilotAbortedError(call + " in a pilot run");
    }

    public static void exit(int status) {
        if (PilotUtil.isDryRun()) {
            stop("System.exit(" + status + ")");
        }
        System.exit(status);
    }

    public static void exit(Runtime r, int status) {
        exit(status);
    }

    public static void halt(Runtime r, int status) {
        if (PilotUtil.isDryRun()) {
            stop("Runtime.halt(" + status + ")");
        }
        r.halt(status);
    }

    public static void addShutdownHook(Runtime r, Thread hook) {
        if (!PilotUtil.isDryRun()) {
            r.addShutdownHook(hook);
        }
    }

    // ---- properties ----

    /** The properties of the current run, if it has changed or enumerated them, or of production. */
    private static Properties properties() {
        Object copy = PilotUtil.isDryRun() ? State.existingCopy(System.getProperties(), PilotUtil.getPilotID()) : null;
        return copy == null ? System.getProperties() : (Properties) copy;
    }

    public static Properties getProperties() {
        return PilotUtil.isDryRun() ? (Properties) State.copy(System.getProperties()) : System.getProperties();
    }

    public static void setProperties(Properties p) {
        if (PilotUtil.isDryRun()) {
            Properties mine = getProperties();
            mine.clear();
            mine.putAll(p);
        } else {
            System.setProperties(p);
        }
    }

    public static String getProperty(String key) {
        return properties() == System.getProperties() ? System.getProperty(key) : properties().getProperty(key);
    }

    public static String getProperty(String key, String otherwise) {
        String v = getProperty(key);
        return v == null ? otherwise : v;
    }

    public static String setProperty(String key, String value) {
        return PilotUtil.isDryRun() ? (String) getProperties().setProperty(key, value) : System.setProperty(key, value);
    }

    public static String clearProperty(String key) {
        return PilotUtil.isDryRun() ? (String) getProperties().remove(key) : System.clearProperty(key);
    }

    public static boolean getBoolean(String key) {
        return key != null && !key.isEmpty() && Boolean.parseBoolean(getProperty(key));
    }

    public static Integer getInteger(String key) {
        return getInteger(key, null);
    }

    public static Integer getInteger(String key, int otherwise) {
        Integer v = getInteger(key, null);
        return v == null ? (Integer) otherwise : v;
    }

    public static Integer getInteger(String key, Integer otherwise) {
        try {
            return key == null || key.isEmpty() || getProperty(key) == null ? otherwise
                    : Integer.decode(getProperty(key));
        } catch (NumberFormatException e) {
            return otherwise;
        }
    }

    public static Long getLong(String key) {
        return getLong(key, null);
    }

    public static Long getLong(String key, long otherwise) {
        Long v = getLong(key, null);
        return v == null ? (Long) otherwise : v;
    }

    public static Long getLong(String key, Long otherwise) {
        try {
            return key == null || key.isEmpty() || getProperty(key) == null ? otherwise
                    : Long.decode(getProperty(key));
        } catch (NumberFormatException e) {
            return otherwise;
        }
    }
}
