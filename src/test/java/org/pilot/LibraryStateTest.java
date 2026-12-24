package org.pilot;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import org.junit.Test;
import org.pilot.concurrency.LocalRegistry;
import org.pilot.concurrency.ThreadManager;
import org.pilot.hooks.PilotCallbacks;
import org.pilot.hooks.PilotMBeans;

import javax.management.MBeanServer;
import javax.management.MBeanServerFactory;
import javax.management.ObjectName;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntSupplier;

import static org.junit.Assert.*;

/** Objects of libraries that are not instrumented. The settings are in engine.conf. */
public class LibraryStateTest {
    interface Connection {
    }

    static class HttpConnection implements Connection {
    }

    static class AppListener implements IntSupplier {
        @Override
        public int getAsInt() {
            return PilotUtil.getPilotID();
        }
    }

    private static final LocalRegistry REGISTRY = new LocalRegistry();

    private static <T> T pilot(Callable<T> body) throws Exception {
        ThreadManager.setRegistry(REGISTRY);
        int id = REGISTRY.createRun(org.pilot.Policy.defaults());
        try (Scope ignored = PilotUtil.getPilotContextInternal(Context.root(), id).makeCurrent()) {
            return body.call();
        }
    }

    @Test
    @SuppressWarnings("unchecked")
    public void cacheOfALibraryIsCopied() throws Exception {
        AtomicInteger evicted = new AtomicInteger();
        Cache<String, Object> cache = Caffeine.newBuilder().maximumSize(100).executor(Runnable::run)
                .removalListener((k, v, cause) -> evicted.incrementAndGet()).recordStats().build();
        Object value = new AppListener();
        for (int i = 0; i < 100; i++) {
            cache.put("k" + i, value);
        }
        cache.cleanUp();
        pilot(() -> {
            Cache<String, Object> c = (Cache<String, Object>) State.copy(cache);
            assertNotSame(cache, c);
            assertSame(c, State.copy(cache));
            assertSame("objects of the application have shadow fields", value, c.getIfPresent("k7"));
            assertEquals(100, c.asMap().size());
            assertEquals(100, c.policy().eviction().get().hottest(1000).size());
            c.put("pilot", value);
            for (int i = 0; i < 1000; i++) {
                c.put("p" + i, value);
            }
            c.cleanUp();
            assertTrue("the copy evicts", c.asMap().size() <= 100);
            c.invalidateAll();
            c.cleanUp();
            assertEquals(0, c.asMap().size());
            return null;
        });
        assertEquals(100, cache.asMap().size());
        assertNull(cache.getIfPresent("pilot"));
        assertEquals(1, cache.stats().requestCount());
        cache.put("more", value);
        cache.cleanUp();
        assertEquals("the original still works", 100, cache.asMap().size());
    }

    @Test
    public void connectionsOfProductionAreProtected() throws Exception {
        Connection production = new HttpConnection();
        assertFalse(State.isShared(production));
        pilot(() -> {
            assertSame(production, State.copy(production));
            assertTrue(State.isShared(production));
            assertFalse("the run may close its own", State.isShared(new HttpConnection()));
            return null;
        });
        assertFalse("production may close it", State.isShared(production));
    }

    @Test
    public void callbacksOnForeignThreadsBelongToTheRun() throws Exception {
        AppListener l = new AppListener();
        assertSame("production", l, PilotCallbacks.wrap(l, ""));
        int[] ids = pilot(() -> {
            IntSupplier wrapped = (IntSupplier) PilotCallbacks.wrap(l, "");
            int[] seen = {PilotUtil.getPilotID(), 0, 0};
            Thread t = new Thread(() -> {
                seen[1] = wrapped.getAsInt();
                seen[2] = PilotUtil.getPilotID();
            });
            t.start();
            t.join();
            return seen;
        });
        assertEquals(ids[0], ids[1]);
        assertEquals("the thread is a production thread again", 0, ids[2]);
    }

    public interface BeanMBean {
    }

    public static class Bean implements BeanMBean {
    }

    @Test
    public void mbeans() throws Exception {
        MBeanServer s = MBeanServerFactory.newMBeanServer();
        ObjectName old = new ObjectName("test:name=old");
        ObjectName fresh = new ObjectName("test:name=fresh");
        PilotMBeans.registerMBean(s, new Bean(), old);
        pilot(() -> {
            PilotMBeans.unregisterMBean(s, old);
            PilotMBeans.registerMBean(s, new Bean(), fresh);
            assertFalse(PilotMBeans.isRegistered(s, old));
            assertEquals("[test:name=fresh]", PilotMBeans.queryNames(s, new ObjectName("test:*"), null).toString());
            return null;
        });
        assertTrue(s.isRegistered(old));
        assertFalse(s.isRegistered(fresh));
    }
}
