package org.pilot;

import java.util.Date;

/** An event in a pilot run, on any machine. */
public final class Observation {
    public enum Kind {
        /** A process takes part in the run from now on. */
        JOINED,
        /** A traced method, request, or event of ZooKeeper. These are the steps of the context tree. */
        STEP,
        /** A production thread was micro-forked, or received work for its next wait. */
        FORK,
        /** The recovery reported an exception. The text contains the stack trace. */
        ERROR,
        /**
         * Resources that the threads of the run have used in a process, reported at the end; see {@link
         * Summary}.
         */
        USAGE,
        /** How often a step was executed in a process, reported at the end: count and step. */
        COVERAGE,
        /** The end of the run, which is the last observation. The text is the status with its reason. */
        FINISHED
    }

    public final Kind kind;
    public final long timeMillis;
    public final String host;
    /** Unique name of the process. */
    public final String process;
    public final String thread;
    public final String text;

    public Observation(Kind kind, long timeMillis, String host, String process, String thread, String text) {
        this.kind = kind;
        this.timeMillis = timeMillis;
        this.host = host;
        this.process = process;
        this.thread = thread;
        this.text = text;
    }

    /** One line, for the registry. */
    public String encode() {
        return kind + "\t" + timeMillis + "\t" + escape(host) + "\t" + escape(process) + "\t" + escape(thread)
                + "\t" + escape(text);
    }

    public static Observation decode(String line) {
        String[] f = line.split("\t", -1);
        return new Observation(Kind.valueOf(f[0]), Long.parseLong(f[1]), unescape(f[2]), unescape(f[3]),
                unescape(f[4]), unescape(f[5]));
    }

    private static String escape(String s) {
        return s.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n").replace("\r", "\\r");
    }

    private static String unescape(String s) {
        StringBuilder b = new StringBuilder();
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if (c == '\\' && i + 1 < s.length()) {
                char n = s.charAt(++i);
                b.append(n == 't' ? '\t' : n == 'n' ? '\n' : n == 'r' ? '\r' : n);
            } else {
                b.append(c);
            }
        }
        return b.toString();
    }

    @Override
    public String toString() {
        return String.format("%tT.%<tL %-8s [%s] %s%s", new Date(timeMillis), kind, host, text,
                thread.isEmpty() ? "" : " (" + thread + ")");
    }
}
