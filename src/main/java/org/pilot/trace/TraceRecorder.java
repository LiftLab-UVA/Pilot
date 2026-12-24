package org.pilot.trace;

import io.opentelemetry.api.GlobalOpenTelemetry;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import org.pilot.Constants;
import org.pilot.PilotConfig;
import org.pilot.Observation;
import org.pilot.PilotUtil;
import org.pilot.concurrency.Checkpoint;
import org.pilot.concurrency.RunRecorder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * Records the steps of pilot runs and of recorded recoveries in the trace file of the machine:
 * trace id, kind of the line, span of the parent, span, step, host, thread, thread id, and time.
 */
public final class TraceRecorder {
    private static final Logger LOG = LoggerFactory.getLogger(TraceRecorder.class);
    private static final long FLUSH_MILLIS = 50;

    // Kinds of lines.
    private static final String STEP = "STEP";
    /** A step whose result came from a pilot run. */
    static final String REUSED = "REUSED";
    /** A change of a node in ZooKeeper. The span is that of the step that made the change, or "-". */
    static final String CHANGE = "CHANGE";
    /** The call of a production watcher for a change. The parent is determined later, see ExecutionTree. */
    static final String EVENT = "EVENT";

    private static final ConcurrentLinkedQueue<String> QUEUE = new ConcurrentLinkedQueue<>();
    private static volatile boolean initialized;

    private TraceRecorder() {
    }

    /** Opens a span for one step and records its place in the execution tree. */
    public static Context child(Context parent, String step) {
        initializeOpenTelemetry();
        SpanContext p = Span.fromContext(parent).getSpanContext();
        Span span = GlobalOpenTelemetry.get().getTracer("pilot").spanBuilder(step).setParent(parent).startSpan();
        boolean pilot = Constants.isPilotTrace(p.getTraceId());
        if (pilot || Recording.isRecorded(parent)) {
            add(p.getTraceId(), STEP, p.getSpanId(), span.getSpanContext().getSpanId(), step,
                    System.currentTimeMillis());
        }
        if (pilot) {
            RunRecorder.add(PilotUtil.getPilotID(parent), Observation.Kind.STEP, step);
        }
        return parent.with(span);
    }

    static void add(String trace, String kind, String parent, String span, String step, long time) {
        initializeOpenTelemetry();
        Thread t = Thread.currentThread();
        QUEUE.add(String.join("|", trace, kind, parent, span, step.replace('|', '/'), PilotUtil.getHostIdentifier(),
                t.getName().replace('|', '/'), String.valueOf(t.getId()), String.valueOf(time)));
    }

    /** Hook at the entry of both versions of a traced method. */
    public static Scope enterMethod(String method) {
        return (PilotUtil.isDryRun() ? !Checkpoint.isResuming() : Recording.isRecorded())
                ? child(Context.current(), method).makeCurrent() : Scope.noop();
    }

    /** Called before the first span of this process. */
    public static void initializeOpenTelemetry() {
        if (!initialized) {
            initialize();
        }
    }

    private static synchronized void initialize() {
        if (initialized) {
            return;
        }
        try {
            // Spans are written to the trace file, so no exporter is configured.
            OpenTelemetrySdk.builder().setTracerProvider(SdkTracerProvider.builder().build())
                    .buildAndRegisterGlobal();
        } catch (IllegalStateException e) {
            LOG.info("Using the OpenTelemetry instance of the application");
        }
        try {
            Files.write(file(), new byte[0]); // the file contains the runs since the start of this process
        } catch (IOException e) {
            LOG.warn("Cannot create the trace file {}", file(), e);
        }
        ScheduledExecutorService writer = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "pilot-trace-writer");
            t.setDaemon(true);
            return t;
        });
        writer.scheduleWithFixedDelay(TraceRecorder::flushQueue, 0, FLUSH_MILLIS, TimeUnit.MILLISECONDS);
        Runtime.getRuntime().addShutdownHook(new Thread(TraceRecorder::flushQueue, "pilot-trace-flush"));
        initialized = true;
    }

    private static Path file() {
        return Paths.get(PilotConfig.traceFile());
    }

    public static synchronized void flushQueue() {
        List<String> lines = new ArrayList<>();
        for (String l; (l = QUEUE.poll()) != null; ) {
            lines.add(l);
        }
        if (lines.isEmpty()) {
            return;
        }
        try {
            Files.write(file(), lines, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } catch (IOException e) {
            LOG.warn("Lost {} steps of an execution tree", lines.size(), e);
        }
    }
}
