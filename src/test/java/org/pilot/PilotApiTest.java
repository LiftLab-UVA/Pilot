package org.pilot;

import io.opentelemetry.context.Scope;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.pilot.Observation.Kind;
import org.pilot.concurrency.LocalRegistry;
import org.pilot.concurrency.ThreadManager;
import org.pilot.trace.TraceRecorder;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static org.junit.Assert.*;

/** The five functions of table 3 of the paper. */
public class PilotApiTest {
    static Path dir;

    @BeforeClass
    public static void settings() throws IOException {
        dir = Files.createTempDirectory("api");
        System.setProperty("pilot.trace.file", dir.resolve("trace").toString());
    }

    @Before
    public void registry() throws Exception {
        ThreadManager.setRegistry(new LocalRegistry());
    }

    static void step(String name) {
        Scope s = TraceRecorder.enterMethod(name);
        s.close();
    }

    static List<Observation> observe(RunId run, CountDownLatch end) {
        List<Observation> seen = new CopyOnWriteArrayList<>();
        assertEquals(STATUS.RUNNING, Pilot.observe(run, o -> {
            seen.add(o);
            if (o.kind == Kind.FINISHED) {
                end.countDown();
            }
        }));
        return seen;
    }

    static List<String> texts(List<Observation> all, Kind kind) {
        return all.stream().filter(o -> o.kind == kind).map(o -> o.text).collect(Collectors.toList());
    }

    static void sleep(long millis) {
        try {
            ThreadManager.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Test(timeout = 30_000)
    public void aRunIsObservedAndReported() throws Exception {
        CountDownLatch go = new CountDownLatch(1);
        CountDownLatch end = new CountDownLatch(1);
        Path file = dir.resolve("out");
        RunId run = Pilot.start(() -> {
            go.await();
            step("first");
            for (int i = 0; i < 3; i++) {
                step("again");
            }
            Files.write(file, new byte[3_000_000]);
            long until = System.nanoTime() + 100_000_000;
            while (System.nanoTime() < until) {
                Math.sqrt(until);
            }
            PilotUtil.error(new IOException("line 1\nline\t2"));
        }, Policy.defaults());
        assertEquals("nothing is known yet", STATUS.RUNNING, Pilot.report(run).status);
        List<Observation> seen = observe(run, end);
        go.countDown();
        assertEquals(STATUS.FAIL, Pilot.waitFinishOrAbort(run));
        assertEquals("also later", STATUS.FAIL, Pilot.waitFinishOrAbort(run));
        assertEquals("too late", STATUS.FAIL, Pilot.abort(run));

        Summary s = Pilot.report(run);
        assertEquals(STATUS.FAIL, s.status);
        assertEquals("1 error(s)", s.detail);
        assertTrue(s.errors.get(0), s.errors.get(0).contains("line\t2"));
        assertEquals("{again=3, first=1}", s.coverage.toString());
        assertEquals(1, s.usage.size());
        Summary.Usage u = s.usage.get(0);
        assertEquals(1, u.threads);
        assertTrue(s.toString(), u.cpuMillis >= 50 && u.allocatedBytes >= 3_000_000 && u.writtenBytes >= 3_000_000);
        assertTrue(s.toString(), s.durationMillis >= 100 && s.durationMillis < 20_000);
        assertTrue(s.toJson(), s.toJson().contains("\"coverage\":{\"again\":3,\"first\":1}"));

        assertTrue(end.await(10, TimeUnit.SECONDS));
        assertEquals("[first, again, again, again]", texts(seen, Kind.STEP).toString());
        assertEquals(1, texts(seen, Kind.ERROR).size());
        assertEquals("[FAIL: 1 error(s)]", texts(seen, Kind.FINISHED).toString());
        assertEquals(Kind.FINISHED, seen.get(seen.size() - 1).kind);
    }

    @Test(timeout = 30_000)
    public void theTimeOfTheFirstErrorIsReported() {
        RunId run = Pilot.start(() -> {
            sleep(100);
            PilotUtil.error(new IOException("first"));
            sleep(400);
            PilotUtil.error(new IOException("second"));
        }, Policy.defaults());
        assertEquals(STATUS.FAIL, Pilot.waitFinishOrAbort(run));
        Summary s = Pilot.report(run);
        assertTrue(s.toString(), s.firstErrorMillis >= 100 && s.firstErrorMillis < 400 && s.durationMillis >= 500);
        assertTrue(s.toString().contains("First error after: " + s.firstErrorMillis + " ms"));
        assertFalse("the time until the error is what counts", s.toString().contains("Duration"));
    }

    @Test(timeout = 30_000)
    public void exceptionsOfTheEntryPointFailTheRun() {
        RunId run = Pilot.start(() -> {
            throw new IOException("checked");
        }, Policy.defaults().errorGrace(0));
        assertEquals(STATUS.FAIL, Pilot.waitFinishOrAbort(run));
        assertTrue(Pilot.report(run).errors.get(0).contains("checked"));
    }

    @Test(timeout = 30_000)
    public void theTimeBudgetIsKept() {
        long start = System.nanoTime();
        RunId run = Pilot.start(() -> sleep(20_000), Policy.defaults().timeBudget(300));
        assertEquals(STATUS.TIMEOUT, Pilot.waitFinishOrAbort(run));
        assertTrue(System.nanoTime() - start < 5_000_000_000L);
    }

    @Test(timeout = 30_000)
    public void aStopConditionEndsTheRun() {
        RunId run = Pilot.start(() -> {
            step("harmless");
            step("dangerous");
            sleep(20_000);
        }, Policy.defaults().stopWhen(o -> o.kind == Kind.STEP && o.text.equals("dangerous")));
        assertEquals(STATUS.ABORTED, Pilot.waitFinishOrAbort(run));
        assertEquals("stop condition: dangerous", Pilot.report(run).detail);
    }

    @Test(timeout = 30_000)
    public void tooManyThreadsEndTheRun() {
        RunId run = Pilot.start(() -> {
            for (int i = 0; i < 5; i++) {
                PilotUtil.startThread(new Thread(() -> sleep(20_000)));
            }
        }, Policy.defaults().maxThreads(3));
        assertEquals(STATUS.ABORTED, Pilot.waitFinishOrAbort(run));
        assertEquals("more than 3 phantom threads", Pilot.report(run).detail);
    }

    @Test(timeout = 30_000)
    public void abortStopsTheThreads() throws Exception {
        CountDownLatch stopped = new CountDownLatch(1);
        CountDownLatch started = new CountDownLatch(1);
        RunId run = Pilot.start(() -> {
            started.countDown();
            try {
                ThreadManager.sleep(20_000);
            } finally {
                stopped.countDown();
            }
        }, Policy.defaults());
        started.await();
        assertEquals(STATUS.ABORTED, Pilot.abort(run));
        assertTrue(stopped.await(5, TimeUnit.SECONDS));
        assertEquals(STATUS.ABORTED, Pilot.waitFinishOrAbort(run));
        assertEquals("aborted by the caller", Pilot.report(run).detail);
    }

    @Test(expected = IllegalArgumentException.class)
    public void anUnknownRunIsAnError() {
        Pilot.report(RunId.of(1_000_000));
    }

    @Test
    public void observationsSurviveTheRegistry() {
        Observation o = Observation.decode(new Observation(Kind.STEP, 5, "h", "p", "t\\n", "a\tb\nc\\t\r").encode());
        assertEquals("t\\n", o.thread);
        assertEquals("a\tb\nc\\t\r", o.text);
    }
}
