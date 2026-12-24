package org.pilot;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/** The result of a pilot run: status, exceptions, times, resources, and the steps that it has reached. */
public final class Summary {
    /** The resources that the phantom threads of a run have used in one process. */
    public static final class Usage {
        public final String host;
        public final String process;
        /** Number of threads and tasks that took part, and the maximum number at the same time. */
        public final int threads;
        public final int peakThreads;
        public final long cpuMillis;
        public final long allocatedBytes;
        /** Bytes from and to files and non-blocking connections. The kernel does not count others. */
        public final long readBytes;
        public final long writtenBytes;
        /** Nodes of ZooKeeper that were created, changed or deleted, in the view of the run. */
        public final int zooKeeperChanges;

        private Usage(Observation o) {
            host = o.host;
            process = o.process;
            String[] v = o.text.split(" ");
            threads = Integer.parseInt(v[0]);
            peakThreads = Integer.parseInt(v[1]);
            cpuMillis = Long.parseLong(v[2]);
            allocatedBytes = Long.parseLong(v[3]);
            readBytes = Long.parseLong(v[4]);
            writtenBytes = Long.parseLong(v[5]);
            zooKeeperChanges = Integer.parseInt(v[6]);
        }

        public static String encode(int threads, int peak, long cpuMillis, long allocated, long read, long written,
                                    int zooKeeperChanges) {
            return threads + " " + peak + " " + cpuMillis + " " + allocated + " " + read + " " + written + " "
                    + zooKeeperChanges;
        }

        @Override
        public String toString() {
            return String.format("[%s] %d threads, %d ms CPU, %s allocated, "
                            + "%s read, %s written, %d changes in ZooKeeper", host, threads, cpuMillis,
                    size(allocatedBytes), size(readBytes), size(writtenBytes), zooKeeperChanges);
        }

        private static String size(long bytes) {
            return bytes < 1_000 ? bytes + " B" : bytes < 1_000_000 ? bytes / 1_000 + " KB"
                    : bytes < 1_000_000_000 ? String.format("%.1f MB", bytes / 1e6) : String.format("%.2f GB", bytes / 1e9);
        }
    }

    public final RunId id;
    public final STATUS status;
    /** The reason for the status, or "". */
    public final String detail;
    public final long startMillis;
    /** Until now if the run is not over. */
    public final long durationMillis;
    public final List<String> errors;
    /**
     * From the start until the first exception, or -1. The run continues for a while after an error, see
     * {@link Policy}.
     */
    public final long firstErrorMillis;
    /** Has no entry for a process that has crashed, and is empty while the run is not over. */
    public final List<Usage> usage;
    /** Path coverage: the steps that were reached, and how often. */
    public final Map<String, Integer> coverage;
    /** Micro-forks, processes that joined, and similar events, without the steps. */
    public final List<Observation> events;

    Summary(RunId id, RunResult result, List<String> errors, long firstError, List<Observation> observations) {
        this.id = id;
        this.status = result.status;
        this.detail = result.detail;
        this.startMillis = result.startMillis;
        this.durationMillis = result.endMillis - result.startMillis;
        this.errors = Collections.unmodifiableList(new ArrayList<>(errors));
        this.firstErrorMillis = firstError == 0 ? -1 : Math.max(0, firstError - result.startMillis);
        List<Usage> u = new ArrayList<>();
        Map<String, Integer> c = new TreeMap<>();
        List<Observation> e = new ArrayList<>();
        for (Observation o : observations) {
            if (o.kind == Observation.Kind.USAGE) {
                u.add(new Usage(o));
            } else if (o.kind == Observation.Kind.COVERAGE) {
                int space = o.text.indexOf(' ');
                c.merge(o.text.substring(space + 1), Integer.parseInt(o.text.substring(0, space)), Integer::sum);
            } else if (o.kind != Observation.Kind.STEP) {
                e.add(o);
            }
        }
        usage = Collections.unmodifiableList(u);
        coverage = Collections.unmodifiableMap(c);
        events = Collections.unmodifiableList(e);
    }

    @Override
    public String toString() {
        StringBuilder b = new StringBuilder();
        b.append("Pilot ID: ").append(id).append('\n');
        b.append("Status: ").append(status).append(detail.isEmpty() ? "" : ": " + detail).append('\n');
        if (firstErrorMillis >= 0) {
            b.append("First error after: ").append(firstErrorMillis).append(" ms\n"); // the detection time
        } else {
            b.append("Duration: ").append(durationMillis).append(" ms\n");
        }
        usage.forEach(u -> b.append("Resources: ").append(u).append('\n'));
        for (String error : errors) {
            b.append("----------------------------------------\nError Details:\n").append(error).append('\n');
        }
        return b.toString();
    }

    public String toJson() {
        StringBuilder b = new StringBuilder("{\"id\":").append(id).append(",\"status\":\"").append(status)
                .append("\",\"detail\":").append(quote(detail)).append(",\"durationMs\":").append(durationMillis)
                .append(",\"firstErrorMs\":").append(firstErrorMillis).append(",\"errors\":[");
        String comma = "";
        for (String e : errors) {
            b.append(comma).append(quote(e));
            comma = ",";
        }
        b.append("],\"resources\":[");
        comma = "";
        for (Usage u : usage) {
            b.append(comma).append("{\"host\":").append(quote(u.host)).append(",\"threads\":").append(u.threads)
                    .append(",\"peakThreads\":").append(u.peakThreads).append(",\"cpuMs\":").append(u.cpuMillis)
                    .append(",\"allocatedBytes\":").append(u.allocatedBytes).append(",\"readBytes\":")
                    .append(u.readBytes).append(",\"writtenBytes\":").append(u.writtenBytes)
                    .append(",\"zooKeeperChanges\":").append(u.zooKeeperChanges).append('}');
            comma = ",";
        }
        b.append("],\"coverage\":{");
        comma = "";
        for (Map.Entry<String, Integer> e : coverage.entrySet()) {
            b.append(comma).append(quote(e.getKey())).append(':').append(e.getValue());
            comma = ",";
        }
        return b.append("}}").toString();
    }

    private static String quote(String s) {
        StringBuilder q = new StringBuilder("\"");
        for (char c : s.toCharArray()) {
            if (c == '"' || c == '\\') {
                q.append('\\').append(c);
            } else if (c < 0x20) {
                q.append(String.format("\\u%04x", (int) c));
            } else {
                q.append(c);
            }
        }
        return q.append('"').toString();
    }
}
