package org.pilot.hooks;

import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import org.pilot.PilotUtil;
import org.pilot.State;
import org.pilot.concurrency.PilotAbortedError;
import org.pilot.concurrency.ThreadManager;
import org.pilot.concurrency.Ticket;
import org.pilot.trace.Recording;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Context for callbacks. Libraries that are not instrumented, such as asynchronous HTTP clients,
 * call listeners of the target system on threads of their own. The engine wraps the listeners
 * that are passed to the calls listed as callback_calls.
 */
public final class PilotCallbacks {
    private static final Logger LOG = LoggerFactory.getLogger(PilotCallbacks.class);

    private PilotCallbacks() {
    }

    /** @param last the method that will be called last in any case, or "" if there is no such method */
    public static Object wrap(Object callback, String last) {
        if (callback == null || !PilotUtil.isDryRun() && !Recording.isRecorded() || !State.isInstrumented(callback.getClass())
                || Proxy.isProxyClass(callback.getClass())) {
            return callback; // classes of the library itself need no context
        }
        Set<Class<?>> interfaces = new LinkedHashSet<>();
        for (Class<?> c = callback.getClass(); c != null; c = c.getSuperclass()) {
            for (Class<?> i : c.getInterfaces()) {
                interfaces.add(i);
            }
        }
        return Proxy.newProxyInstance(callback.getClass().getClassLoader(), interfaces.toArray(new Class<?>[0]),
                new Handler(callback, Context.current(), last));
    }

    private static final class Handler implements InvocationHandler {
        private final Object target;
        private final Context ctx;
        private final String last;
        /** The run waits for the library until it has called the last method. */
        private final Ticket pending;

        Handler(Object target, Context ctx, String last) {
            this.target = target;
            this.ctx = ctx;
            this.last = last;
            this.pending = last.isEmpty() || !PilotUtil.isDryRun() ? null : Ticket.register();
        }

        @Override
        public Object invoke(Object proxy, Method m, Object[] args) throws Throwable {
            if (m.getDeclaringClass() == Object.class) {
                return m.getName().equals("equals") ? (Object) (proxy == args[0]) : m.invoke(target, args);
            }
            try {
                m.setAccessible(true);
                if (PilotUtil.getPilotID(ctx) == 0) { // part of a recorded recovery
                    try (Scope ignored = ctx.makeCurrent()) {
                        return m.invoke(target, args);
                    }
                }
                if (PilotUtil.getPilotID() == PilotUtil.getPilotID(ctx)) {
                    return m.invoke(target, args);
                }
                Ticket ticket;
                try (Scope ignored = ctx.makeCurrent()) {
                    ticket = Ticket.register();
                } catch (PilotAbortedError e) {
                    LOG.info("Dropped a callback: {}", e.getMessage());
                    return null;
                }
                try (Scope ignored = ThreadManager.enter(ctx, ticket)) {
                    return m.invoke(target, args);
                }
            } catch (InvocationTargetException e) {
                throw e.getCause();
            } finally {
                if (pending != null && m.getName().equals(last)) {
                    pending.close();
                }
            }
        }
    }
}
