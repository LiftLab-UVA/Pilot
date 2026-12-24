package org.pilot.trace;

import org.pilot.trace.ExecutionTree.Node;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;

/**
 * Similarity of the execution trees of a pilot run and of the real recovery (paper 6.6).
 *
 * The tree edit distance is the smallest number of steps to insert, delete or rename that turns one
 * tree into the other. It is computed with the algorithm of Zhang and Shasha. The similarity is 1 -
 * distance / size of the larger tree. Two steps are equal if their names and machines are equal,
 * apart from sequence numbers of ZooKeeper. Steps of the pilot run below a result that the recovery
 * has reused are not compared.
 */
public final class TreeComparison {
    /** An ordered tree in postorder. */
    private static final class Tree {
        final List<Node> nodes = new ArrayList<>();
        final List<String> labels = new ArrayList<>();
        /** Index of the leftmost leaf below each node. */
        final List<Integer> left = new ArrayList<>();
        final List<Integer> keyRoots = new ArrayList<>();

        Tree(Node root, Map<Node, Boolean> cut) {
            add(root, cut);
            Map<Integer, Integer> last = new TreeMap<>();
            for (int i = 0; i < nodes.size(); i++) {
                last.put(left.get(i), i);
            }
            keyRoots.addAll(last.values());
            keyRoots.sort(null);
        }

        private int add(Node n, Map<Node, Boolean> cut) {
            int first = -1;
            if (!cut.containsKey(n)) {
                for (Node c : n.children) {
                    int l = add(c, cut);
                    first = first < 0 ? l : first;
                }
            }
            first = first < 0 ? nodes.size() : first;
            nodes.add(n);
            labels.add(label(n));
            left.add(first);
            return first;
        }

        int size() {
            return nodes.size();
        }
    }

    private static String label(Node n) {
        return "[" + n.host.split("\\.")[0] + "] " + n.step.replaceAll("\\d{10,}", "N");
    }

    /** Number of steps that are compared. */
    public final int pilotSteps;
    public final int recoverySteps;
    public final int distance;

    private final Tree a;
    private final Tree b;
    private final int[][] distances;

    public TreeComparison(ExecutionTree pilot, ExecutionTree recovery) {
        Map<Node, Boolean> cut = new HashMap<>();
        Map<String, Deque<Node>> candidates = new HashMap<>();
        for (Node n : pilot.root.all()) {
            candidates.computeIfAbsent(label(n), k -> new ArrayDeque<>()).add(n);
        }
        for (Node n : recovery.root.all()) {
            Node origin = candidates.getOrDefault(label(n), new ArrayDeque<>()).poll();
            if (n.reused && origin != null) {
                cut.put(origin, true);
            }
        }
        a = new Tree(pilot.root, cut);
        b = new Tree(recovery.root, cut);
        pilotSteps = a.size();
        recoverySteps = b.size();
        distances = new int[a.size()][b.size()];
        for (int i : a.keyRoots) {
            for (int j : b.keyRoots) {
                forests(i, j);
            }
        }
        distance = distances[a.size() - 1][b.size() - 1];
    }

    /** Between 0 and 1. */
    public double similarity() {
        return Math.max(0, 1 - (double) distance / Math.max(pilotSteps, recoverySteps));
    }

    private int rename(int i, int j) {
        return a.labels.get(i).equals(b.labels.get(j)) ? 0 : 1;
    }

    /** Computes the distances between all subtrees that share the leftmost leaf with node i or node j. */
    private void forests(int i, int j) {
        int li = a.left.get(i);
        int lj = b.left.get(j);
        int[][] d = new int[i - li + 2][j - lj + 2];
        for (int x = 1; x < d.length; x++) {
            d[x][0] = x;
        }
        Arrays.setAll(d[0], y -> y);
        for (int x = 1; x < d.length; x++) {
            int p = li + x - 1;
            for (int y = 1; y < d[0].length; y++) {
                int q = lj + y - 1;
                int best = Math.min(d[x - 1][y], d[x][y - 1]) + 1;
                if (a.left.get(p) == li && b.left.get(q) == lj) {
                    d[x][y] = Math.min(best, d[x - 1][y - 1] + rename(p, q));
                    distances[p][q] = d[x][y];
                } else {
                    d[x][y] = Math.min(best, d[a.left.get(p) - li][b.left.get(q) - lj] + distances[p][q]);
                }
            }
        }
    }

    @Override
    public String toString() {
        return String.format(Locale.ROOT, "Similarity: %.2f%%", 100 * similarity());
    }
}
