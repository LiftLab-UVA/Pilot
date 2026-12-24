package org.pilot.concurrency;

import org.pilot.PilotUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiConsumer;

/**
 * The pilot runs that were ended or aborted, as recorded in this process.
 *
 * abort() is called by production threads that conflict with a phantom thread, so it must never
 * block: it only marks the run, and leaves the cleanup, which accesses ZooKeeper, to a daemon
 * thread.
 */
public final class PilotRuns {
    private static final Logger LOG = LoggerFactory.getLogger(PilotRuns.class);

    private static final Map<Integer, String> ABORTED = new ConcurrentHashMap<>();

    private static volatile BiConsumer<Integer, String> abortHandler = (id, reason) -> { };

    private PilotRuns() {
    }

    public static void setAbortHandler(BiConsumer<Integer, String> handler) {
        abortHandler = handler;
    }

    public static void abort(int pilotId, String reason) {
        if (pilotId == 0 || ABORTED.putIfAbsent(pilotId, reason) != null) {
            return;
        }
        Background.run(() -> {
            LOG.warn("Aborting pilot run {}: {}", pilotId, reason);
            abortHandler.accept(pilotId, reason);
        });
    }

    /**
     * For phantom threads, which may block. The run is recorded as aborted when this method returns.
     * Otherwise its last thread could leave before that, and the run would count as successful.
     */
    static PilotAbortedError abortNow(int pilotId, String reason) {
        if (ABORTED.putIfAbsent(pilotId, reason) == null) {
            LOG.warn("Aborting pilot run {}: {}", pilotId, reason);
            abortHandler.accept(pilotId, reason);
        }
        return new PilotAbortedError("pilot run " + pilotId + " stopped: " + reason);
    }

    /** Marks a run that ended, so that leftover phantom threads stop at their next check. */
    static void over(int pilotId) {
        ABORTED.putIfAbsent(pilotId, "the run is over");
    }

    public static boolean isAborted(int pilotId) {
        return ABORTED.containsKey(pilotId);
    }

    public static String abortReason(int pilotId) {
        return ABORTED.get(pilotId);
    }

    /** Called by phantom threads at every place where they may wait. */
    public static void checkAborted() {
        checkAborted(PilotUtil.getPilotID());
    }

    static void checkAborted(int id) {
        String reason = ABORTED.get(id);
        if (reason != null) {
            throw new PilotAbortedError("pilot run " + id + " stopped: " + reason);
        }
    }
}
