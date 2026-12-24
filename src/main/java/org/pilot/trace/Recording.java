package org.pilot.trace;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import io.opentelemetry.api.trace.TraceFlags;
import io.opentelemetry.api.trace.TraceState;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import io.opentelemetry.sdk.trace.IdGenerator;
import org.pilot.Constants;
import org.pilot.PilotConfig;
import org.pilot.concurrency.Background;
import org.pilot.concurrency.ThreadManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.Callable;
import java.util.concurrent.Executor;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Records the execution tree of a real recovery, to compare it with that of the pilot run before it
 * (paper 6.6). The recovery executes in production mode. Only a span is propagated, in the same way
 * as the context of a pilot run: through tasks, threads, callbacks, HTTP requests, signals to
 * service threads, and events of ZooKeeper.
 *
 * An event of ZooKeeper does not contain its cause. All processes therefore record their changes in
 * ZooKeeper while a recovery is recorded, and {@link ExecutionTree} joins changes and events.
 */
public final class Recording {
    private static final Logger LOG = LoggerFactory.getLogger(Recording.class);

    /** HTTP header. */
    public static final String HEADER = "PilotRecording";

    private static int id;
    /** Trace id of the recovery that is being recorded, or null if there is none. */
    private static volatile String active;

    private Recording() {
    }

    // ---- life cycle ----

    /** Starts to record the calling thread and everything that it causes on all machines. */
    public static Scope start() {
        int next;
        try {
            next = ThreadManager.registry().startRecording();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return Scope.noop();
        } catch (Exception e) {
            LOG.warn("The recovery is not recorded", e);
            return Scope.noop();
        }
        follow(next, 0);
        LOG.info("Recording recovery {}", next);
        return under(IdGenerator.random().generateSpanId()).makeCurrent();
    }

    /** Called when this process learns of a recording, which ends after the time limit of a pilot run. */
    public static synchronized void follow(int recording, long ageMillis) {
        long left = PilotConfig.timeoutMillis() - ageMillis;
        if (recording <= id || left <= 0) {
            return;
        }
        id = recording;
        active = Constants.recoveryTraceId(recording);
        Background.after(left, () -> end(recording));
    }

    private static synchronized void end(int recording) {
        if (id == recording) {
            active = null;
        }
    }

    public static boolean isActive() {
        return active != null;
    }

    static boolean isRecorded(Context ctx) {
        String a = active;
        return a != null && a.equals(Span.fromContext(ctx).getSpanContext().getTraceId());
    }

    /** Whether the calling thread works for the recovery that is being recorded. */
    public static boolean isRecorded() {
        return active != null && isRecorded(Context.current());
    }

    private static Context under(String spanId) {
        String a = active;
        return a == null ? Context.current() : Context.current().with(Span.wrap(SpanContext.createFromRemoteParent(
                a, spanId, TraceFlags.getSampled(), TraceState.getDefault())));
    }

    // ---- HTTP ----

    public static String header() {
        return String.valueOf(Constants.idOf(Span.current().getSpanContext().getTraceId()));
    }

    /** Continues the recovery that has sent a request. */
    public static Scope enterRemote(String header, String spanId, String what) {
        follow(Integer.parseInt(header), 0);
        return TraceRecorder.child(under(spanId), what).makeCurrent();
    }

    // ---- ZooKeeper ----

    /** Records that this process has changed a node, for the recovery or for other work. */
    public static void changed(String change, long timeMillis) {
        String a = active;
        if (a != null) {
            TraceRecorder.add(a, TraceRecorder.CHANGE, "-",
                    isRecorded() ? Span.current().getSpanContext().getSpanId() : "-", change, timeMillis);
        }
    }

    /** Opens a step for the call of a production watcher. */
    public static Scope event(String change) {
        String a = active;
        if (a == null) {
            return Scope.noop();
        }
        String span = IdGenerator.random().generateSpanId();
        TraceRecorder.add(a, TraceRecorder.EVENT, "-", span, change, System.currentTimeMillis());
        return under(span).makeCurrent();
    }

    // ---- reuse ----

    /** Records that the recovery reused the result of a step from a pilot run. */
    public static void reused(String step) {
        if (isRecorded()) {
            SpanContext s = Span.current().getSpanContext();
            TraceRecorder.add(s.getTraceId(), TraceRecorder.REUSED, s.getSpanId(),
                    IdGenerator.random().generateSpanId(), step, System.currentTimeMillis());
        }
    }

    // ---- work for other threads; each returns its argument if nothing is recorded ----

    public static Runnable wrap(Runnable r) {
        // Comparable tasks are not wrapped, because the queue of the executor may order them.
        return r == null || r instanceof Comparable || !isRecorded() ? r : Context.current().wrap(r);
    }

    public static <T> Callable<T> wrap(Callable<T> c) {
        return c == null || c instanceof Comparable || !isRecorded() ? c : Context.current().wrap(c);
    }

    public static <T> Supplier<T> wrap(Supplier<T> s) {
        return s == null || !isRecorded() ? s : Context.current().wrapSupplier(s);
    }

    public static Executor wrap(Executor e) {
        return e == null || !isRecorded() ? e : Context.current().wrap(e);
    }

    public static <A> Consumer<A> wrap(Consumer<A> f) {
        return f == null || !isRecorded() ? f : Context.current().wrapConsumer(f);
    }

    public static <A, B> BiConsumer<A, B> wrap(BiConsumer<A, B> f) {
        return f == null || !isRecorded() ? f : Context.current().wrapConsumer(f);
    }

    public static <A, R> Function<A, R> wrap(Function<A, R> f) {
        return f == null || !isRecorded() ? f : Context.current().wrapFunction(f);
    }

    public static <A, B, R> BiFunction<A, B, R> wrap(BiFunction<A, B, R> f) {
        return f == null || !isRecorded() ? f : Context.current().wrapFunction(f);
    }
}
