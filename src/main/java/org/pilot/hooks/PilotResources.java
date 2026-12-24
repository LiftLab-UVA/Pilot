package org.pilot.hooks;

import org.pilot.PilotUtil;
import org.pilot.concurrency.PhantomThreads;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** Handles calls on resources that a run and production both use. */
public final class PilotResources {
    private static final Logger LOG = LoggerFactory.getLogger(PilotResources.class);
    private static final Set<String> REPORTED = ConcurrentHashMap.newKeySet();

    private PilotResources() {
    }

    /**
     * First statement of the methods in deferred_methods, by which production releases memory that a run
     * may be reading. While there is a run, the call is deferred until its end.
     *
     * @return whether the method must return now
     */
    public static boolean deferred(Class<?> owner, String name, Object self, Object[] args) {
        if (PilotUtil.isDryRun()) {
            return false;
        }
        return PhantomThreads.defer(() -> {
            for (Method m : owner.getDeclaredMethods()) {
                if (m.getName().equals(name) && m.getParameterCount() == args.length) {
                    try {
                        m.setAccessible(true);
                        m.invoke(self, args);
                    } catch (InvocationTargetException e) {
                        LOG.warn("Deferred call of {} failed", m, e.getCause());
                    } catch (IllegalAccessException e) {
                        throw new IllegalStateException(e);
                    }
                    return;
                }
            }
        });
    }

    /** Called before a call that no hook isolates. */
    public static void notIsolated(String call) {
        if (PilotUtil.isDryRun() && REPORTED.add(call)) {
            LOG.warn("Pilot run {} calls {}, which is not isolated", PilotUtil.getPilotID(), call);
        }
    }

    /** Called before a call that no hook isolates and that would change production. */
    public static void refuse(String call) {
        if (PilotUtil.isDryRun()) {
            UnsupportedOperationException e = new UnsupportedOperationException(call + " is not isolated");
            PilotUtil.error(e);
            throw e;
        }
    }
}
