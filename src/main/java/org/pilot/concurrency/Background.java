package org.pilot.concurrency;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/** A single thread for work of the runtime that must not delay the calling thread. */
public final class Background {
    private static final Logger LOG = LoggerFactory.getLogger(Background.class);

    private static final ScheduledThreadPoolExecutor EXECUTOR = new ScheduledThreadPoolExecutor(1, r -> {
        Thread t = new Thread(r, "pilot-background");
        t.setDaemon(true);
        return t;
    });

    private Background() {
    }

    public static void run(Runnable r) {
        EXECUTOR.execute(guarded(r));
    }

    public static void after(long millis, Runnable r) {
        EXECUTOR.schedule(guarded(r), millis, TimeUnit.MILLISECONDS);
    }

    private static Runnable guarded(Runnable r) {
        return () -> {
            try {
                r.run();
            } catch (PilotAbortedError e) {
                LOG.debug("The run is over: {}", e.getMessage());
            } catch (Throwable t) {
                LOG.error("Background work of the pilot runtime failed", t);
            }
        };
    }
}
