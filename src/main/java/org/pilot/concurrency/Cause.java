package org.pilot.concurrency;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Context;

/**
 * Determines the parent step of what a service thread does. After a service thread was woken by a
 * signal, its steps are children of the step that has sent the signal, until the thread waits
 * again. After a wait has timed out, its steps have no parent and are not part of an execution
 * tree. This applies to the service threads of a pilot run, and to those of production while a
 * recovery is recorded.
 *
 * Only the span in the context is changed, not the mode.
 */
final class Cause {
    private static final ThreadLocal<Boolean> CHANGED = ThreadLocal.withInitial(() -> false);

    private Cause() {
    }

    private static void set(Span span) {
        CHANGED.set(true);
        // Stays current until the next change, so there is no scope to close.
        Context.current().with(span).makeCurrent();
    }

    /** The calling service thread was woken by a thread with this context. */
    static void is(Context signaller) {
        set(Span.fromContext(signaller));
    }

    /** The calling service thread waits. */
    static void none() {
        set(Span.getInvalid());
    }

    /** Whether the context was changed since the last call. */
    static boolean forget() {
        boolean changed = CHANGED.get();
        CHANGED.remove();
        return changed;
    }
}
