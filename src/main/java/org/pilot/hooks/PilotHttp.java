package org.pilot.hooks;

import io.opentelemetry.api.trace.Span;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import org.pilot.Pilot;
import org.pilot.PilotConfig;
import org.pilot.PilotUtil;
import org.pilot.Policy;
import org.pilot.RunId;
import org.pilot.concurrency.PilotAbortedError;
import org.pilot.concurrency.SpawnChain;
import org.pilot.concurrency.ThreadManager;
import org.pilot.concurrency.Ticket;
import org.pilot.trace.Recording;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.servlet.ServletOutputStream;
import javax.servlet.ServletRequest;
import javax.servlet.ServletResponse;
import javax.servlet.WriteListener;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;
import javax.servlet.http.HttpServletResponseWrapper;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintWriter;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Pilot runs over HTTP.
 *
 * Outgoing requests of a run carry its id. The servlet filter of the receiver continues the run. A
 * request from an operator with the query parameter pilot=true starts a run: the filter handles the
 * request in pilot mode, waits for everything it has triggered on all nodes, and answers with the
 * result of the run. The target system does not have to be changed for this.
 *
 * With pilot.trace=true instead, the command is executed in production mode, and its execution tree
 * is recorded.
 */
public final class PilotHttp {
    private static final String PARAMETER = PilotConfig.get("pilot.http.parameter", "pilot");

    private static final Logger LOG = LoggerFactory.getLogger(PilotHttp.class);

    private final Scope scope;
    private final Context started;     // set if this request started the run
    private final ServletResponse response;
    private ServletResponse sink;

    private PilotHttp(Scope scope, Context started, ServletResponse response) {
        this.scope = scope;
        this.started = started;
        this.response = response;
        this.sink = response;
    }

    // ---- receiving ----

    /** Hook before the original doFilter. */
    public static PilotHttp enter(ServletRequest request, ServletResponse response) {
        if (PilotUtil.isDryRun() || !(request instanceof HttpServletRequest)) {
            return new PilotHttp(Scope.noop(), null, response);
        }
        HttpServletRequest http = (HttpServletRequest) request;
        String id = http.getHeader(PilotUtil.PILOT_ID);
        if (id != null) {
            int run = Integer.parseInt(id);
            // Fails if the run is over, because the request must not be executed in production mode then.
            return new PilotHttp(PilotUtil.enterRemote(run, http.getHeader(PilotUtil.SPAN_ID),
                    http.getHeader(SpawnChain.HEADER), http.getMethod() + " " + http.getRequestURI()), null, response);
        }
        if (requested(http.getQueryString(), PARAMETER)) {
            Context ctx = PilotUtil.newRun(policy(http.getQueryString()));
            Ticket ticket;
            try (Scope ignored = ctx.makeCurrent()) {
                ticket = Ticket.register();
            }
            PilotHttp p = new PilotHttp(ThreadManager.enter(ctx, ticket), ctx, response);
            p.sink = new Sink((HttpServletResponse) response);
            return p;
        }
        String recording = http.getHeader(Recording.HEADER);
        if (recording != null) {
            return new PilotHttp(Recording.enterRemote(recording, http.getHeader(PilotUtil.SPAN_ID),
                    http.getMethod() + " " + http.getRequestURI()), null, response);
        }
        if (requested(http.getQueryString(), PARAMETER + ".trace")) {
            return new PilotHttp(Recording.start(), null, response);
        }
        return new PilotHttp(Scope.noop(), null, response);
    }

    /** Uses only the query string, because reading parameters would consume the body of a form. */
    private static boolean requested(String query, String parameter) {
        if (query != null) {
            for (String p : query.split("&")) {
                if (p.equals(parameter + "=true")) {
                    return true;
                }
            }
        }
        return false;
    }

    /**
     * The default policy, changed by parameters that are named after it, for example
     * pilot.timeout.ms=60000&amp;pilot.max.threads=20.
     */
    static Policy policy(String query) {
        Policy policy = Policy.defaults();
        for (String p : query.split("&")) {
            String value = p.substring(p.indexOf('=') + 1);
            if (p.startsWith(PARAMETER + ".timeout.ms=")) {
                policy = policy.timeBudget(Long.parseLong(value));
            } else if (p.startsWith(PARAMETER + ".error.grace.ms=")) {
                policy = policy.errorGrace(Long.parseLong(value));
            } else if (p.startsWith(PARAMETER + ".max.threads=")) {
                policy = policy.maxThreads(Integer.parseInt(value));
            }
        }
        return policy;
    }

    /** The response object for the original doFilter. */
    public static ServletResponse response(PilotHttp p) {
        return p.sink;
    }

    /**
     * Exception handler of doFilter. The sender of a request inside a run receives the error as in
     * production and handles it. An error of the command itself fails the run.
     */
    public static void failed(PilotHttp p, Throwable t) throws IOException {
        if (p.started != null) {
            PilotUtil.error(t);
            exit(p);
        } else {
            p.scope.close();
            PilotHttp.<RuntimeException>sneak(t);
        }
    }

    @SuppressWarnings("unchecked")
    private static <T extends Throwable> void sneak(Throwable t) throws T {
        throw (T) t;
    }

    /** Hook after doFilter returned. */
    public static void exit(PilotHttp p) throws IOException {
        if (p.started == null) {
            p.scope.close();
            return;
        }
        HttpServletResponse r = (HttpServletResponse) p.response;
        int code = ((HttpServletResponse) p.sink).getStatus();
        if (code >= 400) {
            PilotUtil.error(new IllegalStateException("the command failed with HTTP status " + code + ": "
                    + ((Sink) p.sink).text()));
        }
        p.scope.close();
        RunId run = RunId.of(PilotUtil.getPilotID(p.started));
        Pilot.waitFinishOrAbort(run);
        byte[] body = ("{\"pilot\":" + Pilot.report(run).toJson() + "}\n").getBytes(StandardCharsets.UTF_8);
        r.setStatus(200);
        r.setContentType("application/json;charset=UTF-8");
        r.setContentLength(body.length);
        r.getOutputStream().write(body);
        r.flushBuffer();
    }

    /** Discards the normal answer of the command. */
    private static final class Sink extends HttpServletResponseWrapper {
        private final ByteArrayOutputStream body = new ByteArrayOutputStream();
        private int status = 200;
        private PrintWriter writer;

        Sink(HttpServletResponse r) {
            super(r);
        }

        String text() {
            if (writer != null) {
                writer.flush();
            }
            return new String(body.toByteArray(), StandardCharsets.UTF_8);
        }

        @Override
        public ServletOutputStream getOutputStream() {
            return new ServletOutputStream() {
                @Override
                public void write(int b) {
                    body.write(b);
                }

                @Override
                public boolean isReady() {
                    return true;
                }

                @Override
                public void setWriteListener(WriteListener l) {
                    throw new IllegalStateException("asynchronous writes are not supported in pilot runs");
                }
            };
        }

        @Override
        public PrintWriter getWriter() {
            if (writer == null) {
                writer = new PrintWriter(new java.io.OutputStreamWriter(body, StandardCharsets.UTF_8));
            }
            return writer;
        }

        @Override
        public void setStatus(int sc) {
            status = sc;
        }

        @Override
        public void setStatus(int sc, String message) {
            status = sc;
        }

        @Override
        public int getStatus() {
            return status;
        }

        @Override
        public void sendError(int sc) {
            status = sc;
        }

        @Override
        public void sendError(int sc, String message) {
            status = sc;
            getWriter().print(message);
        }

        @Override
        public void flushBuffer() {
        }

        @Override
        public void setHeader(String name, String value) {
        }

        @Override
        public void addHeader(String name, String value) {
        }

        @Override
        public void setContentType(String type) {
        }

        @Override
        public void setContentLength(int len) {
        }

        @Override
        public void setContentLengthLong(long len) {
        }

        @Override
        public void reset() {
            body.reset();
        }
    }

    // ---- sending ----

    private static final Map<Class<?>, Method> SETTERS = new ConcurrentHashMap<>();

    /**
     * Hook before a client sends a request. Works with every request class that has a method
     * setHeader(String, String) or header(String, String): Apache HttpClient, Jetty, OkHttp.
     */
    public static void inject(Object request) {
        if (request == null) {
            return;
        }
        if (!PilotUtil.isDryRun()) {
            if (Recording.isRecorded()) {
                record(request);
            }
            return;
        }
        try {
            Method m = SETTERS.computeIfAbsent(request.getClass(), PilotHttp::setter);
            m.invoke(request, PilotUtil.PILOT_ID, String.valueOf(PilotUtil.getPilotID()));
            m.invoke(request, PilotUtil.SPAN_ID, Span.current().getSpanContext().getSpanId());
            String spawns = SpawnChain.header();
            if (!spawns.isEmpty()) {
                m.invoke(request, SpawnChain.HEADER, spawns);
            }
        } catch (ReflectiveOperationException | RuntimeException e) {
            // Without the header, the receiver would execute the request in production mode.
            IllegalStateException failure =
                    new IllegalStateException("Cannot mark a request of " + request.getClass(), e);
            PilotUtil.error(failure);
            throw new PilotAbortedError(failure.getMessage());
        }
    }

    private static void record(Object request) {
        try {
            Method m = SETTERS.computeIfAbsent(request.getClass(), PilotHttp::setter);
            m.invoke(request, Recording.HEADER, Recording.header());
            m.invoke(request, PilotUtil.SPAN_ID, Span.current().getSpanContext().getSpanId());
        } catch (ReflectiveOperationException | RuntimeException e) {
            LOG.warn("The recovery is not recorded across a request of {}", request.getClass(), e);
        }
    }

    private static Method setter(Class<?> c) {
        for (String name : new String[]{"setHeader", "header"}) {
            try {
                Method m = c.getMethod(name, String.class, String.class);
                m.setAccessible(true);
                return m;
            } catch (NoSuchMethodException e) {
                // try the next method name
            }
        }
        throw new IllegalStateException("no method to set a header in " + c.getName());
    }
}
