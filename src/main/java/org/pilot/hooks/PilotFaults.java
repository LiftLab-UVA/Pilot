package org.pilot.hooks;

import org.pilot.PilotConfig;
import org.pilot.PilotUtil;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * Fault injection for experiments, without changes to the target system. The engine adds the calls
 * to the methods listed as fault_methods and hold_methods. A fault is active while its marker file
 * exists in the directory pilot.fault.dir. Without that setting, no fault is injected.
 */
public final class PilotFaults {
    private static final String DIR = PilotConfig.get("pilot.fault.dir", "");

    private PilotFaults() {
    }

    private static boolean marked(String name) {
        if (DIR.isEmpty()) {
            return false;
        }
        Path marker = Paths.get(DIR, name);
        return Files.exists(marker);
    }

    /** Throws the exception type named in the marker DIR/fault.METHOD. */
    public static void inject(String method, String exceptionClass) {
        if (marked("fault." + method)) {
            PilotFaults.<RuntimeException>sneak(create(exceptionClass, "injected fault in " + method));
        }
    }

    /** Whether production calls of the method are currently skipped. Pilot runs always execute it. */
    public static boolean held(String method) {
        return !PilotUtil.isDryRun() && marked("hold." + method);
    }

    private static Throwable create(String type, String message) {
        try {
            return (Throwable) Class.forName(type, true, Thread.currentThread().getContextClassLoader()).getConstructor(String.class).newInstance(message);
        } catch (ReflectiveOperationException | ClassCastException e) {
            throw new IllegalStateException("Cannot inject " + type, e);
        }
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> void sneak(Throwable t) throws T {
        throw (T) t;
    }
}
