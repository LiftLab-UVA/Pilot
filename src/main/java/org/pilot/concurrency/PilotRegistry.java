package org.pilot.concurrency;

import org.pilot.Observation;
import org.pilot.Policy;
import org.pilot.RunResult;
import org.pilot.STATUS;

import java.util.Collections;
import java.util.List;
import java.util.function.IntConsumer;

/** Cluster-wide status registry (paper section 4.2.1). */
public interface PilotRegistry {
    /** Creates a run and returns its id, unique in the cluster and never 0. */
    int createRun(Policy policy) throws Exception;

    /**
     * Notifies all processes that a real recovery is recorded, see Recording.
     *
     * @return its id, greater than the last one
     */
    int startRecording() throws Exception;

    /** The limits of a run; the defaults if it is over. */
    Policy policy(int pilotId) throws Exception;

    boolean isRunning(int pilotId) throws Exception;

    /** Adds a registration. Fails if the run is over, so that late tasks do not start. */
    void register(int pilotId, String threadId) throws Exception;

    void deregister(int pilotId, String threadId) throws Exception;

    /** Registrations of a run, or null once the run is over. */
    List<String> threads(int pilotId) throws Exception;

    /** Whether a registration stands for threads and tasks, and not for an undelivered event. */
    default boolean isThread(String registration) {
        return true;
    }

    /** The registrations among these whose process has disappeared. */
    default List<String> abandoned(List<String> registrations) throws Exception {
        return Collections.emptyList();
    }

    /** Makes sure that this process is notified of the end of a run, even if the run is already over. */
    default void follow(int pilotId) throws Exception {
    }

    void reportError(int pilotId, String error) throws Exception;

    List<String> errors(int pilotId) throws Exception;

    /** The time of the first error, by the same clock as the times of result(); 0 without errors. */
    long firstError(int pilotId) throws Exception;

    /** Adds an observation to a run, also after its end. */
    void observe(int pilotId, List<Observation> observations) throws Exception;

    /**
     * The observations of all processes, without the first ones that the caller has already read. Errors
     * are not included.
     */
    List<Observation> observations(int pilotId, int skip) throws Exception;

    /** Null for an unknown run. */
    RunResult result(int pilotId) throws Exception;

    /**
     * Ends a run on every node.
     *
     * @return the status of the run, which is the first one that was recorded
     */
    STATUS finish(int pilotId, STATUS status, String detail) throws Exception;

    /** Called on every node when a run ends for any reason. */
    void onFinished(IntConsumer listener);
}
