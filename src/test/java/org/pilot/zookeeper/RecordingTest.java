package org.pilot.zookeeper;

import io.opentelemetry.context.Scope;
import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.Op;
import org.apache.zookeeper.ZooDefs.Ids;
import org.junit.Test;
import org.pilot.Constants;
import org.pilot.PilotUtil;
import org.pilot.hooks.PilotHttp;
import org.pilot.trace.ExecutionTree;
import org.pilot.trace.Recording;
import org.pilot.trace.TraceRecorder;
import org.pilot.trace.TreeComparison;

import javax.servlet.http.HttpServletRequest;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.*;

/** Execution trees of real recoveries, across ZooKeeper and HTTP. */
public class RecordingTest extends ZkFixture {
    private static List<String> trace() throws Exception {
        TraceRecorder.flushQueue();
        return Files.readAllLines(Paths.get(System.getProperty("pilot.trace.file")));
    }

    private static void step(String name) {
        TraceRecorder.enterMethod(name).close();
    }

    private static ExecutionTree ofPilotRun(Body b) throws Exception {
        int[] id = new int[1];
        pilot(() -> {
            id[0] = PilotUtil.getPilotID();
            b.run();
        });
        return ExecutionTree.of(trace(), Constants.pilotTraceId(id[0]));
    }

    /** Simulates the request to another machine in this process. */
    public static final class Request {
        final Map<String, String> headers = new HashMap<>();

        public void setHeader(String name, String value) {
            headers.put(name, value);
        }

        void handle(String query, Body b) throws Exception {
            HttpServletRequest r = (HttpServletRequest) Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[]{HttpServletRequest.class}, (p, m, args) -> {
                        switch (m.getName()) {
                            case "getHeader":
                                return headers.get((String) args[0]);
                            case "getQueryString":
                                return query;
                            case "getMethod":
                                return "GET";
                            default:
                                return m.getName().equals("getRequestURI") ? "/solr/x" : null;
                        }
                    });
            PilotHttp p = PilotHttp.enter(r, null);
            try {
                b.run();
            } finally {
                PilotHttp.exit(p);
            }
        }
    }

    private static Thread remote(Body b) {
        Request r = new Request();
        PilotHttp.inject(r);
        Thread t = new Thread(() -> {
            try {
                r.handle("x=1", b);
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        });
        t.start();
        return t;
    }

    @Test
    public void eventsBelongToTheStepThatHasChangedTheNode() throws Exception {
        create("/r");
        create("/r/data", "0", CreateMode.PERSISTENT);
        Semaphore events = new Semaphore(0);
        Body watch = () -> {
            events.drainPermits();
            ShadowZooKeeper.getData(zk, "/r/data", e -> {
                step("onData");
                events.release();
            }, null);
            ShadowZooKeeper.getChildren(zk, "/r", e -> {
                step("onChildren");
                events.release();
            }, null);
        };
        Body recovery = () -> {
            try (Scope ignored = TraceRecorder.enterMethod("setData")) {
                set("/r/data", "1");
            }
            try (Scope ignored = TraceRecorder.enterMethod("multi")) {
                ShadowZooKeeper.multi(zk, Arrays.asList(
                        Op.create("/r/n-", new byte[0], Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT_SEQUENTIAL),
                        Op.check("/r/data", -1)));
            }
            assertTrue(events.tryAcquire(2, 10, TimeUnit.SECONDS));
        };
        watch.run();
        ExecutionTree pilot = ofPilotRun(recovery);
        int id;
        try (Scope ignored = Recording.start()) {
            id = Integer.parseInt(Recording.header());
            recovery.run();
        }
        watch.run();
        set("/r/data", "by somebody else");
        assertTrue(events.tryAcquire(1, 10, TimeUnit.SECONDS));
        ExecutionTree real = ExecutionTree.of(trace(), Constants.recoveryTraceId(id));
        TreeComparison c = new TreeComparison(pilot, real);
        assertEquals(c + pilot.print() + real.print(), 0, c.distance);
        assertEquals(real.print(), 7, real.size());
        assertTrue(real.print(), real.print().contains("[" + PilotUtil.getHostIdentifier().split("\\.")[0]
                + "] NodeDataChanged /solr/r/data"));
        assertEquals(id, registry.recordingSince(0));
        assertEquals(0, registry.recordingSince(System.currentTimeMillis() + 60_000));
    }

    @Test
    public void requestsTakeTheRecordingAlong() throws Exception {
        Body command = () -> {
            try (Scope ignored = TraceRecorder.enterMethod("command")) {
                remote(() -> {
                    step("a");
                    remote(() -> step("b")).join();
                }).join();
            }
        };
        ExecutionTree pilot = ofPilotRun(command);
        new Request().handle("action=RECOVER&pilot.trace=true", () -> {
            assertTrue(Recording.isRecorded());
            assertFalse(PilotUtil.isDryRun());
            command.run();
        });
        assertFalse(Recording.isRecorded());
        ExecutionTree real = ExecutionTree.of(trace(), Constants.recoveryTraceId(registry.recordingSince(0)));
        TreeComparison c = new TreeComparison(pilot, real);
        assertEquals(c + pilot.print() + real.print(), 0, c.distance);
        assertEquals(real.print(), 6, real.size());

        Request plain = new Request();
        PilotHttp.inject(plain);
        assertEquals("other requests stay as they are", 0, plain.headers.size());
    }

    /** A process receives the start of a recording from the registry. */
    @Test
    public void theRecordingIsAnnounced() throws Exception {
        int id = registry.startRecording(); // simulates another process
        for (int i = 0; i < 200; i++) {
            Recording.changed("NodeCreated /announced", 1);
            if (trace().stream().anyMatch(l -> l.startsWith(Constants.recoveryTraceId(id)) && l.contains("/announced"))) {
                return;
            }
            Thread.sleep(20);
        }
        fail("not recorded");
    }
}
