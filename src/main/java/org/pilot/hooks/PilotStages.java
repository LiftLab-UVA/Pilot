package org.pilot.hooks;

import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import org.pilot.PilotUtil;
import org.pilot.concurrency.ThreadManager;
import org.pilot.concurrency.Ticket;
import org.pilot.trace.Recording;

import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.ForkJoinPool;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Replacements for the methods of CompletionStage. A function runs on the thread that completes the
 * previous stage, so it carries the context of the run.
 */
public final class PilotStages {
    private PilotStages() {
    }

    /** Executes a function of a run on a thread that may not belong to it. */
    private static <R> R in(Context ctx, Supplier<R> body) {
        if (PilotUtil.getPilotID() == PilotUtil.getPilotID(ctx)) {
            return body.get();
        }
        Ticket ticket;
        try (Scope ignored = ctx.makeCurrent()) {
            ticket = Ticket.register();
        }
        try (Scope ignored = ThreadManager.enter(ctx, ticket)) {
            return body.get();
        }
    }

    private static Runnable wrap(Runnable f) {
        if (!PilotUtil.isDryRun()) {
            return Recording.wrap(f);
        }
        Context ctx = Context.current();
        return () -> in(ctx, () -> {
            f.run();
            return null;
        });
    }

    private static <A> Consumer<A> wrap(Consumer<A> f) {
        if (!PilotUtil.isDryRun()) {
            return Recording.wrap(f);
        }
        Context ctx = Context.current();
        return a -> in(ctx, () -> {
            f.accept(a);
            return null;
        });
    }

    private static <A, B> BiConsumer<A, B> wrap(BiConsumer<A, B> f) {
        if (!PilotUtil.isDryRun()) {
            return Recording.wrap(f);
        }
        Context ctx = Context.current();
        return (a, b) -> in(ctx, () -> {
            f.accept(a, b);
            return null;
        });
    }

    private static <A, R> Function<A, R> wrap(Function<A, R> f) {
        if (!PilotUtil.isDryRun()) {
            return Recording.wrap(f);
        }
        Context ctx = Context.current();
        return a -> in(ctx, () -> f.apply(a));
    }

    private static <A, B, R> BiFunction<A, B, R> wrap(BiFunction<A, B, R> f) {
        if (!PilotUtil.isDryRun()) {
            return Recording.wrap(f);
        }
        Context ctx = Context.current();
        return (a, b) -> in(ctx, () -> f.apply(a, b));
    }

    /** The executor for stages without an explicit one. */
    private static Executor common() {
        return PilotExecutors.inContext(ForkJoinPool.commonPool());
    }

    public static <T, U> CompletionStage<U> thenApply(CompletionStage<T> s, Function<? super T, ? extends U> f) {
        return s.thenApply(wrap(f));
    }

    public static <T, U> CompletionStage<U> thenApplyAsync(CompletionStage<T> s, Function<? super T, ? extends U> f) {
        return PilotUtil.isDryRun() ? s.thenApplyAsync(wrap(f), common()) : s.thenApplyAsync(wrap(f));
    }

    public static <T, U> CompletionStage<U> thenApplyAsync(CompletionStage<T> s,
            Function<? super T, ? extends U> f, Executor e) {
        return s.thenApplyAsync(wrap(f), PilotExecutors.inContext(e));
    }

    public static <T> CompletionStage<Void> thenAccept(CompletionStage<T> s, Consumer<? super T> f) {
        return s.thenAccept(wrap(f));
    }

    public static <T> CompletionStage<Void> thenAcceptAsync(CompletionStage<T> s, Consumer<? super T> f) {
        return PilotUtil.isDryRun() ? s.thenAcceptAsync(wrap(f), common()) : s.thenAcceptAsync(wrap(f));
    }

    public static <T> CompletionStage<Void> thenAcceptAsync(CompletionStage<T> s, Consumer<? super T> f, Executor e) {
        return s.thenAcceptAsync(wrap(f), PilotExecutors.inContext(e));
    }

    public static <T> CompletionStage<Void> thenRun(CompletionStage<T> s, Runnable f) {
        return s.thenRun(wrap(f));
    }

    public static <T> CompletionStage<Void> thenRunAsync(CompletionStage<T> s, Runnable f) {
        return PilotUtil.isDryRun() ? s.thenRunAsync(wrap(f), common()) : s.thenRunAsync(wrap(f));
    }

    public static <T> CompletionStage<Void> thenRunAsync(CompletionStage<T> s, Runnable f, Executor e) {
        return s.thenRunAsync(wrap(f), PilotExecutors.inContext(e));
    }

    public static <T, U, V> CompletionStage<V> thenCombine(CompletionStage<T> s, CompletionStage<? extends U> o,
            BiFunction<? super T, ? super U, ? extends V> f) {
        return s.thenCombine(o, wrap(f));
    }

    public static <T, U, V> CompletionStage<V> thenCombineAsync(CompletionStage<T> s, CompletionStage<? extends U> o,
            BiFunction<? super T, ? super U, ? extends V> f) {
        return PilotUtil.isDryRun() ? s.thenCombineAsync(o, wrap(f), common()) : s.thenCombineAsync(o, wrap(f));
    }

    public static <T, U, V> CompletionStage<V> thenCombineAsync(CompletionStage<T> s, CompletionStage<? extends U> o,
            BiFunction<? super T, ? super U, ? extends V> f, Executor e) {
        return s.thenCombineAsync(o, wrap(f), PilotExecutors.inContext(e));
    }

    public static <T, U> CompletionStage<Void> thenAcceptBoth(CompletionStage<T> s, CompletionStage<? extends U> o,
            BiConsumer<? super T, ? super U> f) {
        return s.thenAcceptBoth(o, wrap(f));
    }

    public static <T, U> CompletionStage<Void> thenAcceptBothAsync(CompletionStage<T> s, CompletionStage<? extends U> o,
            BiConsumer<? super T, ? super U> f) {
        return PilotUtil.isDryRun() ? s.thenAcceptBothAsync(o, wrap(f), common()) : s.thenAcceptBothAsync(o, wrap(f));
    }

    public static <T, U> CompletionStage<Void> thenAcceptBothAsync(CompletionStage<T> s, CompletionStage<? extends U> o,
            BiConsumer<? super T, ? super U> f, Executor e) {
        return s.thenAcceptBothAsync(o, wrap(f), PilotExecutors.inContext(e));
    }

    public static <T> CompletionStage<Void> runAfterBoth(CompletionStage<T> s, CompletionStage<?> o, Runnable f) {
        return s.runAfterBoth(o, wrap(f));
    }

    public static <T> CompletionStage<Void> runAfterBothAsync(CompletionStage<T> s, CompletionStage<?> o,
            Runnable f) {
        return PilotUtil.isDryRun() ? s.runAfterBothAsync(o, wrap(f), common()) : s.runAfterBothAsync(o, wrap(f));
    }

    public static <T> CompletionStage<Void> runAfterBothAsync(CompletionStage<T> s, CompletionStage<?> o,
            Runnable f, Executor e) {
        return s.runAfterBothAsync(o, wrap(f), PilotExecutors.inContext(e));
    }

    public static <T, U> CompletionStage<U> applyToEither(CompletionStage<T> s, CompletionStage<? extends T> o,
            Function<? super T, U> f) {
        return s.applyToEither(o, wrap(f));
    }

    public static <T, U> CompletionStage<U> applyToEitherAsync(CompletionStage<T> s, CompletionStage<? extends T> o,
            Function<? super T, U> f) {
        return PilotUtil.isDryRun() ? s.applyToEitherAsync(o, wrap(f), common()) : s.applyToEitherAsync(o, wrap(f));
    }

    public static <T, U> CompletionStage<U> applyToEitherAsync(CompletionStage<T> s, CompletionStage<? extends T> o,
            Function<? super T, U> f, Executor e) {
        return s.applyToEitherAsync(o, wrap(f), PilotExecutors.inContext(e));
    }

    public static <T> CompletionStage<Void> acceptEither(CompletionStage<T> s, CompletionStage<? extends T> o,
            Consumer<? super T> f) {
        return s.acceptEither(o, wrap(f));
    }

    public static <T> CompletionStage<Void> acceptEitherAsync(CompletionStage<T> s, CompletionStage<? extends T> o,
            Consumer<? super T> f) {
        return PilotUtil.isDryRun() ? s.acceptEitherAsync(o, wrap(f), common()) : s.acceptEitherAsync(o, wrap(f));
    }

    public static <T> CompletionStage<Void> acceptEitherAsync(CompletionStage<T> s, CompletionStage<? extends T> o,
            Consumer<? super T> f, Executor e) {
        return s.acceptEitherAsync(o, wrap(f), PilotExecutors.inContext(e));
    }

    public static <T> CompletionStage<Void> runAfterEither(CompletionStage<T> s, CompletionStage<?> o, Runnable f) {
        return s.runAfterEither(o, wrap(f));
    }

    public static <T> CompletionStage<Void> runAfterEitherAsync(CompletionStage<T> s, CompletionStage<?> o,
            Runnable f) {
        return PilotUtil.isDryRun() ? s.runAfterEitherAsync(o, wrap(f), common()) : s.runAfterEitherAsync(o, wrap(f));
    }

    public static <T> CompletionStage<Void> runAfterEitherAsync(CompletionStage<T> s, CompletionStage<?> o,
            Runnable f, Executor e) {
        return s.runAfterEitherAsync(o, wrap(f), PilotExecutors.inContext(e));
    }

    public static <T, U> CompletionStage<U> thenCompose(CompletionStage<T> s,
            Function<? super T, ? extends CompletionStage<U>> f) {
        return s.thenCompose(wrap(f));
    }

    public static <T, U> CompletionStage<U> thenComposeAsync(CompletionStage<T> s,
            Function<? super T, ? extends CompletionStage<U>> f) {
        return PilotUtil.isDryRun() ? s.thenComposeAsync(wrap(f), common()) : s.thenComposeAsync(wrap(f));
    }

    public static <T, U> CompletionStage<U> thenComposeAsync(CompletionStage<T> s,
            Function<? super T, ? extends CompletionStage<U>> f, Executor e) {
        return s.thenComposeAsync(wrap(f), PilotExecutors.inContext(e));
    }

    public static <T> CompletionStage<T> whenComplete(CompletionStage<T> s,
            BiConsumer<? super T, ? super Throwable> f) {
        return s.whenComplete(wrap(f));
    }

    public static <T> CompletionStage<T> whenCompleteAsync(CompletionStage<T> s,
            BiConsumer<? super T, ? super Throwable> f) {
        return PilotUtil.isDryRun() ? s.whenCompleteAsync(wrap(f), common()) : s.whenCompleteAsync(wrap(f));
    }

    public static <T> CompletionStage<T> whenCompleteAsync(CompletionStage<T> s,
            BiConsumer<? super T, ? super Throwable> f, Executor e) {
        return s.whenCompleteAsync(wrap(f), PilotExecutors.inContext(e));
    }

    public static <T, U> CompletionStage<U> handle(CompletionStage<T> s,
            BiFunction<? super T, Throwable, ? extends U> f) {
        return s.handle(wrap(f));
    }

    public static <T, U> CompletionStage<U> handleAsync(CompletionStage<T> s,
            BiFunction<? super T, Throwable, ? extends U> f) {
        return PilotUtil.isDryRun() ? s.handleAsync(wrap(f), common()) : s.handleAsync(wrap(f));
    }

    public static <T, U> CompletionStage<U> handleAsync(CompletionStage<T> s,
            BiFunction<? super T, Throwable, ? extends U> f, Executor e) {
        return s.handleAsync(wrap(f), PilotExecutors.inContext(e));
    }

    public static <T> CompletionStage<T> exceptionally(CompletionStage<T> s, Function<Throwable, ? extends T> f) {
        return s.exceptionally(wrap(f));
    }
}
