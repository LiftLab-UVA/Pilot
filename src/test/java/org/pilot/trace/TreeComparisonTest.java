package org.pilot.trace;

import org.junit.Test;
import org.pilot.Constants;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

import static org.junit.Assert.*;

public class TreeComparisonTest {
    /** Parses a tree such as a(b,c(d)). A name that ends with ! is a reused result. */
    private static ExecutionTree tree(String s) {
        int[] at = {0};
        return new ExecutionTree(node(s, at));
    }

    private static ExecutionTree.Node node(String s, int[] at) {
        int start = at[0];
        while (at[0] < s.length() && "(,)".indexOf(s.charAt(at[0])) < 0) {
            at[0]++;
        }
        String name = s.substring(start, at[0]);
        ExecutionTree.Node n = new ExecutionTree.Node(name.replace("!", ""), "h", "1", 0, name.endsWith("!"));
        if (at[0] < s.length() && s.charAt(at[0]) == '(') {
            do {
                at[0]++;
                n.children.add(node(s, at));
            } while (s.charAt(at[0]) == ',');
            at[0]++;
        }
        return n;
    }

    private static int distance(String a, String b) {
        return new TreeComparison(tree(a), tree(b)).distance;
    }

    @Test
    public void knownDistances() {
        assertEquals(0, distance("a(b,c(d))", "a(b,c(d))"));
        assertEquals("rename", 1, distance("a(b,c)", "a(b,x)"));
        assertEquals("insert between", 1, distance("a(b,c)", "a(x(b,c))"));
        assertEquals("delete a leaf", 1, distance("a(b,c)", "a(c)"));
        assertEquals("the order counts", 2, distance("a(b,c)", "a(c,b)"));
        assertEquals("Zhang and Shasha", 2, distance("f(d(a,c(b)),e)", "f(c(d(a,b)),e)"));
    }

    @Test
    public void similarity() {
        TreeComparison c = new TreeComparison(tree("a(b,c(d),c(d))"), tree("a(b,c(d),x)"));
        assertEquals(2, c.distance);
        assertEquals(1 - 2 / 6.0, c.similarity(), 1e-9);
        assertEquals("Similarity: 66.67%", c.toString());
        assertEquals(1, new TreeComparison(tree("a(b)"), tree("a(b)")).similarity(), 0);
    }

    @Test
    public void numbersOfZooKeeperDoNotCount() {
        assertEquals(0, distance("a(/q/qn-0000000010)", "a(/q/qn-0000000012)"));
        assertEquals(1, distance("a(/shard1)", "a(/shard2)"));
    }

    /** The second transfer was reused, the first one not. */
    @Test
    public void whatThePilotRunDidForAReusedResultIsLeftOut() {
        TreeComparison c = new TreeComparison(tree("a(get(GET,x),get(GET,x),b)"), tree("a(get(GET,x),get!,b)"));
        assertEquals(0, c.distance);
        assertEquals("GET and x are left out", 6, c.pilotSteps);
        c = new TreeComparison(tree("a(b)"), tree("a(b,get!)"));
        assertEquals("the run has no such step", 1, c.distance);
        assertEquals(2, c.pilotSteps);
    }

    // ---- against the definition ----

    private static final Map<String, Integer> KNOWN = new HashMap<>();

    private static String text(List<ExecutionTree.Node> forest) {
        StringBuilder s = new StringBuilder();
        forest.forEach(n -> s.append(n.step).append('(').append(text(n.children)).append(')'));
        return s.toString();
    }

    private static int size(List<ExecutionTree.Node> forest) {
        return forest.stream().mapToInt(n -> n.all().size()).sum();
    }

    /** Reference implementation: the recursion over the last trees of two forests. */
    private static int simple(List<ExecutionTree.Node> a, List<ExecutionTree.Node> b) {
        if (a.isEmpty() || b.isEmpty()) {
            return size(a) + size(b);
        }
        String key = text(a) + " " + text(b);
        Integer known = KNOWN.get(key);
        if (known != null) {
            return known;
        }
        ExecutionTree.Node x = a.get(a.size() - 1);
        ExecutionTree.Node y = b.get(b.size() - 1);
        List<ExecutionTree.Node> restA = a.subList(0, a.size() - 1);
        List<ExecutionTree.Node> restB = b.subList(0, b.size() - 1);
        List<ExecutionTree.Node> openA = new ArrayList<>(restA);
        openA.addAll(x.children);
        List<ExecutionTree.Node> openB = new ArrayList<>(restB);
        openB.addAll(y.children);
        int d = Math.min(Math.min(simple(openA, b), simple(a, openB)) + 1,
                simple(restA, restB) + simple(x.children, y.children) + (x.step.equals(y.step) ? 0 : 1));
        KNOWN.put(key, d);
        return d;
    }

    private static ExecutionTree random(Random r) {
        List<ExecutionTree.Node> nodes = new ArrayList<>();
        int n = 1 + r.nextInt(9);
        for (int i = 0; i < n; i++) {
            ExecutionTree.Node x = new ExecutionTree.Node("" + (char) ('a' + r.nextInt(3)), "h", "1", 0, false);
            if (i > 0) {
                nodes.get(r.nextInt(i)).children.add(x);
            }
            nodes.add(x);
        }
        return new ExecutionTree(nodes.get(0));
    }

    @Test
    public void randomTrees() {
        Random r = new Random(1);
        for (int i = 0; i < 3000; i++) {
            ExecutionTree a = random(r);
            ExecutionTree b = random(r);
            TreeComparison c = new TreeComparison(a, b);
            String trees = text(Arrays.asList(a.root)) + " " + text(Arrays.asList(b.root));
            assertEquals(trees, simple(Arrays.asList(a.root), Arrays.asList(b.root)), c.distance);
        }
    }

    // ---- trace files ----

    private static String line(String kind, String parent, String span, String step, long time) {
        return String.join("|", Constants.recoveryTraceId(7), kind, parent, span, step, "h.example.org", "t", "5",
                String.valueOf(time));
    }

    @Test
    public void treesFromTraceFiles() {
        List<String> lines = Arrays.asList(
                line("STEP", "root", "1", "A.first", 100),
                line("STEP", "1", "3", "A.z", 101), // the order is kept, although the time is the same
                line("STEP", "1", "2", "A.y", 101),
                line("CHANGE", "-", "3", "NodeDataChanged /a", 102),
                line("EVENT", "-", "4", "NodeDataChanged /a", 105),
                line("STEP", "4", "5", "B.woken", 106),
                line("CHANGE", "-", "-", "NodeDataChanged /a", 200), // by another process
                line("EVENT", "-", "6", "NodeDataChanged /a", 205),
                line("EVENT", "-", "7", "NodeDeleted /b", 206),
                line("REUSED", "2", "8", "C.get", 207),
                "half a li",
                line("STEP", "root", "9", "A.second", 210).replace(Constants.recoveryTraceId(7), Constants.pilotTraceId(7)));
        ExecutionTree t = ExecutionTree.of(lines, Constants.recoveryTraceId(7));
        assertEquals("Tree size: 7, Displaying: 7 nodes\n"
                + "[pilotexecution] ROOT (tid=0, ts=0)\n"
                + "└── [h] first (tid=5, ts=100)\n"
                + "    ├── [h] z (tid=5, ts=101)\n"
                + "    │   └── [h] NodeDataChanged /a (tid=5, ts=105)\n"
                + "    │       └── [h] woken (tid=5, ts=106)\n"
                + "    └── [h] y (tid=5, ts=101)\n"
                + "        └── [h] get (tid=5, ts=207)\n", t.print());
        assertEquals(1, t.root.all().stream().filter(n -> n.reused).count());
        assertNull(ExecutionTree.of(lines, Constants.recoveryTraceId(8)));
    }

    @Test
    public void longTreesAreCutOff() {
        List<String> lines = new ArrayList<>();
        for (int i = 0; i < 80; i++) {
            lines.add(line("STEP", "root", "s" + i, "A.m" + i, i));
        }
        String s = ExecutionTree.of(lines, Constants.recoveryTraceId(7)).print();
        assertTrue(s, s.startsWith("Tree size: 81, Displaying: 50 nodes\n"));
        assertTrue(s, s.endsWith("├── [h] m48 (tid=5, ts=48)\n└── [...31 more descendants hidden]\n"));
    }
}
