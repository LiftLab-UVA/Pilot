package org.pilot;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;

/**
 * How pilot runs treat objects of library classes outside of the JDK, by the settings include,
 * exclude, copied_types and shared_types of the configuration with which the engine has
 * instrumented the system. The property pilot.engine.conf names that file.
 */
final class LibraryTypes {
    enum Kind {
        /** Instrumented: the object itself has shadow fields. */
        INSTRUMENTED,
        /** A run gets a copy of the object with everything that it refers to. */
        COPIED,
        /** Declared as shared: immutable, or an external resource. */
        SHARED,
        /** Not declared. */
        UNKNOWN
    }

    private static final Logger LOG = LoggerFactory.getLogger(LibraryTypes.class);
    private static final Properties CONF = load();
    private static final List<String> INCLUDE = list("include");
    private static final List<String> EXCLUDE = list("exclude");
    private static final List<String> COPIED = list("copied_types");
    private static final List<String> SHARED = list("shared_types");
    private static final List<String> SNAPSHOT = list("snapshot_types");
    private static final Map<Class<?>, Kind> KINDS = new ConcurrentHashMap<>();

    private LibraryTypes() {
    }

    private static Properties load() {
        Properties p = new Properties();
        String file = PilotConfig.get("pilot.engine.conf", "");
        if (file.isEmpty()) {
            // Without this setting, runs would share objects with production that have to be copied.
            throw new IllegalStateException("The property pilot.engine.conf is not set. "
                    + "It must name the configuration with which the engine has instrumented the system.");
        }
        try (InputStream in = Files.newInputStream(Paths.get(file))) {
            p.load(in);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot read the engine configuration " + file, e);
        }
        return p;
    }

    private static List<String> list(String key) {
        List<String> l = new ArrayList<>();
        for (String s : CONF.getProperty(key, "").split(",")) {
            if (!s.trim().isEmpty()) {
                l.add(s.trim());
            }
        }
        return l;
    }

    private static boolean matches(List<String> patterns, String name) {
        for (String p : patterns) {
            if (p.endsWith("*") ? name.startsWith(p.substring(0, p.length() - 1)) : name.equals(p)) {
                return true;
            }
        }
        return false;
    }

    /** Whether a run copies all fields of such an object at the same time. */
    static boolean isSnapshot(Class<?> c) {
        return matches(SNAPSHOT, c.getName());
    }

    static Kind of(Class<?> c) {
        Kind k = KINDS.get(c);
        if (k == null) {
            k = classify(c);
            if (KINDS.putIfAbsent(c, k) == null && k == Kind.UNKNOWN
                    && !c.getName().startsWith("java.")) { // these are copied or refused, see LibraryCopy
                LOG.warn("Pilot runs share instances of {} with production; see copied_types and shared_types",
                        c.getName());
            }
        }
        return k;
    }

    static boolean isInstrumented(Class<?> c) {
        return of(c) == Kind.INSTRUMENTED;
    }

    private static Kind classify(Class<?> c) {
        String name = c.getName();
        if (matches(COPIED, name)) {
            return Kind.COPIED;
        }
        if (matches(INCLUDE, name) && !matches(EXCLUDE, name)) {
            return Kind.INSTRUMENTED;
        }
        return name.startsWith("org.pilot.") || name.startsWith("io.opentelemetry.") || isDeclaredShared(c)
                ? Kind.SHARED : Kind.UNKNOWN;
    }

    /** A class counts as shared if a class or interface that it extends or implements is declared as shared. */
    private static boolean isDeclaredShared(Class<?> c) {
        if (c == null || c == Object.class) {
            return false;
        }
        if (matches(SHARED, c.getName()) || isDeclaredShared(c.getSuperclass())) {
            return true;
        }
        for (Class<?> i : c.getInterfaces()) {
            if (isDeclaredShared(i)) {
                return true;
            }
        }
        return false;
    }
}
