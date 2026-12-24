package org.pilot.trace;

import org.pilot.Constants;
import org.pilot.PilotConfig;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.PriorityQueue;
import java.util.Set;

/**
 * The steps of a pilot run, or of a recorded recovery, on all machines, linked by causality (paper
 * 4.3). Built from the trace files, see {@link TraceRecorder}.
 */
public final class ExecutionTree {
    /** Maximum number of steps that print() shows. */
    private static final int SHOWN = 50;
    /** Maximum difference between the clocks of two machines. */
    private static final long CLOCK_SKEW_MILLIS = 2;

    static final class Node {
        final String step;
        final String host;
        final String thread;
        final long time;
        /** Whether the recovery reused the result of a pilot run, so that there is nothing below this step. */
        final boolean reused;
        final List<Node> children = new ArrayList<>();

        Node(String step, String host, String thread, long time, boolean reused) {
            this.step = step;
            this.host = host;
            this.thread = thread;
            this.time = time;
            this.reused = reused;
        }

        /** This node and all nodes below it in preorder. */
        List<Node> all() {
            List<Node> all = new ArrayList<>();
            Deque<Node> stack = new ArrayDeque<>();
            stack.push(this);
            while (!stack.isEmpty()) {
                Node n = stack.pop();
                all.add(n);
                for (int i = n.children.size() - 1; i >= 0; i--) {
                    stack.push(n.children.get(i));
                }
            }
            return all;
        }
    }

    final Node root;

    ExecutionTree(Node root) {
        this.root = root;
    }

    /** @return null if no machine has a trace of the run */
    public static ExecutionTree ofPilotRun(int id) {
        return of(readAll(), Constants.pilotTraceId(id));
    }

    /** @return null if no machine has a trace of the recovery */
    public static ExecutionTree ofRecovery(int id) {
        return of(readAll(), Constants.recoveryTraceId(id));
    }

    // ---- reading ----

    private static List<String> readAll() {
        List<String> lines = new ArrayList<>();
        for (String server : PilotConfig.servers()) {
            try {
                lines.addAll(read(server));
            } catch (IOException e) {
                System.err.println("Cannot read the trace of " + server + ": " + e.getMessage());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        return lines;
    }

    private static List<String> read(String server) throws IOException, InterruptedException {
        Process p = new ProcessBuilder("ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", server,
                "cat '" + PilotConfig.traceFile() + "'").redirectError(ProcessBuilder.Redirect.INHERIT).start();
        List<String> lines = new ArrayList<>();
        try (BufferedReader r = new BufferedReader(
                new InputStreamReader(p.getInputStream(), StandardCharsets.UTF_8))) {
            for (String l; (l = r.readLine()) != null; ) {
                lines.add(l);
            }
        }
        if (p.waitFor() != 0) {
            throw new IOException("ssh ended with code " + p.exitValue());
        }
        return lines;
    }

    /** One line of a trace file. */
    private static final class Line {
        final String kind;
        final String parent;
        final String span;
        final String step;
        final String host;
        final String thread;
        final long time;

        Line(String[] f) {
            kind = f[1];
            parent = f[2];
            span = f[3];
            step = f[4];
            host = f[5];
            thread = f[7];
            time = Long.parseLong(f[8]);
        }
    }

    /**
     * Builds the tree from trace lines. Steps without a known cause are left out with everything below
     * them. These are events of ZooKeeper that were not caused by the recovery.
     */
    public static ExecutionTree of(List<String> lines, String traceId) {
        List<Line> steps = new ArrayList<>();
        Map<String, List<Line>> changes = new HashMap<>();
        for (String s : lines) {
            String[] f = s.split("\\|");
            if (f.length != 9 || !f[0].equals(traceId)) {
                continue;
            }
            Line l = new Line(f);
            if (l.kind.equals(TraceRecorder.CHANGE)) {
                changes.computeIfAbsent(l.step, k -> new ArrayList<>()).add(l);
            } else {
                steps.add(l);
            }
        }
        // Every machine writes its steps in order. Many have the same time, so the sort must be stable.
        steps.sort(Comparator.comparingLong(l -> l.time));

        Map<String, Node> nodes = new HashMap<>();
        for (Line l : steps) {
            nodes.put(l.span, new Node(l.step, l.host, l.thread, l.time, l.kind.equals(TraceRecorder.REUSED)));
        }
        Map<String, Node> roots = new HashMap<>();
        for (Line l : steps) {
            String parent = l.kind.equals(TraceRecorder.EVENT) ? cause(l, changes.get(l.step)) : l.parent;
            if (parent.equals("-")) {
                continue;
            }
            Node p = nodes.get(parent);
            if (p == null) {
                p = roots.computeIfAbsent(parent, k -> new Node("ROOT", "pilotexecution", "0", 0, false));
            }
            p.children.add(nodes.get(l.span));
        }
        return roots.isEmpty() ? null : new ExecutionTree(Collections.max(roots.values(),
                Comparator.comparingInt(n -> n.all().size())));
    }

    /** The step that made the last matching change before the event. */
    private static String cause(Line event, List<Line> changes) {
        Line last = null;
        for (Line c : changes == null ? Collections.<Line>emptyList() : changes) {
            long latest = event.time + (c.host.equals(event.host) ? 0 : CLOCK_SKEW_MILLIS);
            if (c.time <= latest && (last == null || c.time >= last.time)) {
                last = c;
            }
        }
        return last == null ? "-" : last.span;
    }

    // ---- printing ----

    public int size() {
        return root.all().size();
    }

    /** The first steps, as a tree. */
    public String print() {
        Set<Node> shown = new HashSet<>();
        PriorityQueue<Node> next = new PriorityQueue<>(Comparator.comparingLong(n -> n.time));
        next.add(root);
        while (!next.isEmpty() && shown.size() < SHOWN) {
            Node n = next.poll();
            shown.add(n);
            next.addAll(n.children);
        }
        StringBuilder s = new StringBuilder("Tree size: ").append(size()).append(", Displaying: ")
                .append(shown.size()).append(" nodes\n");
        print(root, shown, "", "", s);
        return s.toString();
    }

    private static void print(Node n, Set<Node> shown, String indent, String below, StringBuilder s) {
        s.append(indent).append('[').append(n.host.split("\\.")[0]).append("] ")
                .append(n.step.substring(n.step.lastIndexOf('/') < 0 ? n.step.lastIndexOf('.') + 1 : 0))
                .append(" (tid=").append(n.thread).append(", ts=").append(n.time).append(")\n");
        List<Node> visible = new ArrayList<>();
        int hidden = 0;
        for (Node c : n.children) {
            if (shown.contains(c)) {
                visible.add(c);
            } else {
                hidden += c.all().size();
            }
        }
        for (int i = 0; i < visible.size(); i++) {
            boolean last = i == visible.size() - 1 && hidden == 0;
            print(visible.get(i), shown, below + (last ? "└── " : "├── "), below + (last ? "    " : "│   "), s);
        }
        if (hidden > 0) {
            s.append(below).append("└── [...").append(hidden).append(" more descendants hidden]\n");
        }
    }
}
