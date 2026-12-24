package org.pilot;

public final class Constants {
    /** First 24 hex digits of the trace id of every pilot run; the last 8 are the pilot id. */
    private static final String PILOT_TRACE_PREFIX = "6617d8ae962ce21488ca1c96";

    /** The same for recorded recoveries. */
    private static final String RECOVERY_TRACE_PREFIX = "8d3c5e07b1a94f62d05b7a13";

    public static final String defaultSpanId = "0000000000000000";

    private Constants() {
    }

    public static String pilotTraceId(int pilotId) {
        return PILOT_TRACE_PREFIX + String.format("%08x", pilotId);
    }

    public static String recoveryTraceId(int recoveryId) {
        return RECOVERY_TRACE_PREFIX + String.format("%08x", recoveryId);
    }

    /** The id of the pilot run or the recovery. */
    public static int idOf(String traceId) {
        return Integer.parseInt(traceId.substring(PILOT_TRACE_PREFIX.length()), 16);
    }

    public static boolean isPilotTrace(String traceId) {
        return traceId.startsWith(PILOT_TRACE_PREFIX);
    }
}
