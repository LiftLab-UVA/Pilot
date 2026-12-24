package org.pilot;

/** The end of a run, as recorded in the registry. */
public final class RunResult {
    public final STATUS status;
    /** The reason, or "". */
    public final String detail;
    public final long startMillis;
    /** The current time if the run is not over. */
    public final long endMillis;

    public RunResult(STATUS status, String detail, long startMillis, long endMillis) {
        this.status = status;
        this.detail = detail;
        this.startMillis = startMillis;
        this.endMillis = endMillis;
    }

    /** @param text status, or status and reason with ": " in between */
    public static RunResult parse(String text, long startMillis, long endMillis) {
        int colon = text.indexOf(": ");
        return new RunResult(STATUS.valueOf(colon < 0 ? text : text.substring(0, colon)),
                colon < 0 ? "" : text.substring(colon + 2), startMillis, endMillis);
    }

    @Override
    public String toString() {
        return detail.isEmpty() ? status.name() : status + ": " + detail;
    }
}
