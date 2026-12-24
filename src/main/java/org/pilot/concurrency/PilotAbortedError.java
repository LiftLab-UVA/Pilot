package org.pilot.concurrency;

/**
 * Ends a phantom thread whose pilot run was aborted. This is an Error and not an Exception, so that
 * the retry loops and catch-all handlers of the recovery code do not catch it.
 */
public class PilotAbortedError extends Error {
    public PilotAbortedError(String message) {
        super(message);
    }
}
