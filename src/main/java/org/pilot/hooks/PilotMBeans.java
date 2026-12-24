package org.pilot.hooks;

import org.pilot.PilotUtil;
import org.pilot.concurrency.ThreadManager;

import javax.management.InstanceAlreadyExistsException;
import javax.management.InstanceNotFoundException;
import javax.management.MBeanRegistrationException;
import javax.management.MBeanServer;
import javax.management.NotCompliantMBeanException;
import javax.management.ObjectInstance;
import javax.management.ObjectName;
import javax.management.QueryExp;
import java.util.HashSet;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/** The MBean server is shared by the whole JVM. Registrations of a run are visible only to that run. */
public final class PilotMBeans {
    /** Per run: the names it has registered, and the names of production that it has removed (empty). */
    private static final Map<Integer, Map<ObjectName, Optional<ObjectInstance>>> CHANGES = new ConcurrentHashMap<>();

    static {
        ThreadManager.onCleanup(CHANGES::remove);
    }

    private PilotMBeans() {
    }

    private static Map<ObjectName, Optional<ObjectInstance>> changes() {
        return CHANGES.computeIfAbsent(PilotUtil.getPilotID(), k -> new ConcurrentHashMap<>());
    }

    public static ObjectInstance registerMBean(MBeanServer s, Object bean, ObjectName name)
            throws InstanceAlreadyExistsException, MBeanRegistrationException, NotCompliantMBeanException {
        if (!PilotUtil.isDryRun()) {
            return s.registerMBean(bean, name);
        }
        synchronized (changes()) {
            if (isRegistered(s, name)) {
                throw new InstanceAlreadyExistsException(name.toString());
            }
            ObjectInstance i = new ObjectInstance(name, bean.getClass().getName());
            changes().put(name, Optional.of(i));
            return i;
        }
    }

    public static void unregisterMBean(MBeanServer s, ObjectName name)
            throws InstanceNotFoundException, MBeanRegistrationException {
        if (!PilotUtil.isDryRun()) {
            s.unregisterMBean(name);
            return;
        }
        synchronized (changes()) {
            if (!isRegistered(s, name)) {
                throw new InstanceNotFoundException(name.toString());
            }
            changes().put(name, Optional.empty());
        }
    }

    public static boolean isRegistered(MBeanServer s, ObjectName name) {
        if (PilotUtil.isDryRun()) {
            Optional<ObjectInstance> changed = changes().get(name);
            if (changed != null) {
                return changed.isPresent();
            }
        }
        return s.isRegistered(name);
    }

    public static Set<ObjectName> queryNames(MBeanServer s, ObjectName pattern, QueryExp query) {
        Set<ObjectName> names = s.queryNames(pattern, query);
        if (PilotUtil.isDryRun()) {
            names = new HashSet<>(names);
            for (Map.Entry<ObjectName, Optional<ObjectInstance>> e : changes().entrySet()) {
                if (!e.getValue().isPresent()) {
                    names.remove(e.getKey());
                } else if (pattern == null || pattern.apply(e.getKey())) {
                    names.add(e.getKey());
                }
            }
        }
        return names;
    }
}
