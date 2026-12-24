package org.pilot.concurrency;

import io.opentelemetry.context.Context;
import io.opentelemetry.context.ContextKey;
import org.pilot.PilotConfig;
import org.pilot.PilotUtil;

import java.util.ArrayDeque;
import java.util.Deque;

/**
 * Detection of feedback loops (paper section 4.2.3): f1 starts a phantom thread for f2, which
 * starts one for f1 again, and so on without end. The context of each phantom thread lists the
 * functions that led to it. The list is passed on through thread pools and HTTP requests.
 *
 * The run is aborted when a function occurs in the list more often than pilot.max.spawn.repeats
 * allows.
 */
public final class SpawnChain {
    /** HTTP header. */
    public static final String HEADER = "PilotSpawns";
    private static final ContextKey<SpawnChain> KEY = ContextKey.named("pilot_spawns");
    private static final String SEPARATOR = "|";
    private static final int MAX_HEADER = 4_000;

    private final SpawnChain parent;
    private final String function;

    private SpawnChain(SpawnChain parent, String function) {
        this.parent = parent;
        this.function = function;
    }

    /**
     * The context for a thread that the calling thread starts.
     *
     * @param function the function that the new thread executes
     * @throws PilotAbortedError if that function occurs in the list too often
     */
    public static Context extend(Context ctx, String function) {
        SpawnChain chain = ctx.get(KEY);
        int repeats = 0;
        for (SpawnChain c = chain; c != null; c = c.parent) {
            if (c.function.equals(function)) {
                repeats++;
            }
        }
        SpawnChain extended = new SpawnChain(chain, function);
        if (repeats >= PilotConfig.maxSpawnRepeats()) {
            throw PilotRuns.abortNow(PilotUtil.getPilotID(ctx),
                    "feedback loop of phantom threads: " + extended.lastRound());
        }
        return ctx.with(KEY, extended);
    }

    /** The functions from the previous occurrence of the function to this one. */
    private String lastRound() {
        Deque<String> round = new ArrayDeque<>();
        round.addFirst(function);
        SpawnChain c = parent;
        for (; c != null && !c.function.equals(function); c = c.parent) {
            round.addFirst(c.function);
        }
        round.addFirst(function);
        return String.join(" -> ", round);
    }

    /** The header value for a request to another process; "" if the list is empty. */
    public static String header() {
        StringBuilder s = new StringBuilder();
        for (SpawnChain c = Context.current().get(KEY); c != null; c = c.parent) {
            if (s.length() + c.function.length() >= MAX_HEADER) {
                break; // drops the oldest entries
            }
            s.insert(0, c.function).insert(0, SEPARATOR);
        }
        return s.length() == 0 ? "" : s.substring(1);
    }

    /** The context for a request from another process with this header, which may be null. */
    public static Context received(Context ctx, String header) {
        SpawnChain chain = null;
        if (header != null && !header.isEmpty()) {
            for (String f : header.split("\\" + SEPARATOR)) {
                chain = new SpawnChain(chain, f);
            }
        }
        return ctx.with(KEY, chain);
    }
}
