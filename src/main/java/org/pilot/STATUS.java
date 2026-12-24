package org.pilot;

public enum STATUS {
    /** The run is not over yet. */
    RUNNING,
    /** The recovery code reported an error. */
    FAIL,
    SUCCESS,
    /** The run was stopped before it could finish, for example because of lock contention with production. */
    ABORTED,
    /** The run exceeded pilot.timeout.ms. */
    TIMEOUT
}
