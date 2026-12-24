package org.pilot;

import org.pilot.concurrency.ThreadManager;
import org.pilot.trace.ExecutionTree;
import org.pilot.trace.TreeComparison;
import org.pilot.zookeeper.ZooKeeperRegistry;

import java.util.List;
import java.util.concurrent.CountDownLatch;

/**
 * Command line access to pilot runs, from any machine.
 *
 * <pre>
 * report [ID]   summary, errors and execution tree of a run
 * compare [ID]  similarity of the execution trees of a run and of the real recovery after it
 * observe [ID]  what happens in a run, until it is over
 * abort [ID]    ends a run on all machines
 * list          status of all recorded runs
 * </pre>
 *
 * Without an ID, the last run is meant. The exit code is 0 if the run succeeded, or was aborted by
 * abort, 1 if not, and 2 on usage errors.
 */
public class Main {
    public static void main(String[] args) throws Exception {
        String command = args.length == 0 ? "report" : args[0];
        try (ZooKeeperRegistry registry = new ZooKeeperRegistry(PilotConfig.zkConnect())) {
            ThreadManager.setRegistry(registry);
            System.exit(run(registry, command, args));
        }
    }

    private static int run(ZooKeeperRegistry registry, String command, String[] args) throws Exception {
        List<Integer> ids = registry.results();
        if ("list".equals(command)) {
            for (int id : ids) {
                System.out.println("Pilot " + id + ": " + registry.result(id));
            }
            return 0;
        }
        if (args.length < 2 && ids.isEmpty()) {
            System.err.println("No pilot run is recorded.");
            return 2;
        }
        RunId id = RunId.of(args.length > 1 ? Integer.parseInt(args[1]) : ids.get(ids.size() - 1));
        if (registry.result(id.asInt()) == null) {
            System.err.println("Pilot run " + id + " is not recorded.");
            return 2;
        }
        switch (command) {
            case "report":
                Summary s = Pilot.report(id);
                System.out.println("========================================");
                System.out.print(s);
                ExecutionTree tree = ExecutionTree.ofPilotRun(id.asInt());
                System.out.println("========================================");
                System.out.println("context tree is");
                System.out.println("========================================");
                System.out.println(tree == null ? "No machine has a trace of this run." : tree.print());
                return exitCode(s.status);
            case "compare":
                return compare(registry, id);
            case "observe":
                CountDownLatch end = new CountDownLatch(1);
                Pilot.observe(id, o -> {
                    System.out.println(o);
                    if (o.kind == Observation.Kind.FINISHED) {
                        end.countDown();
                    }
                });
                end.await();
                return exitCode(registry.result(id.asInt()).status);
            case "abort":
                STATUS status = Pilot.abort(id);
                System.out.println("Pilot " + id + ": " + registry.result(id.asInt()));
                return status == STATUS.ABORTED ? 0 : 1;
            default:
                System.err.println("usage: report [ID] | compare [ID] | observe [ID] | abort [ID] | list");
                return 2;
        }
    }

    private static int compare(ZooKeeperRegistry registry, RunId id) throws Exception {
        int recovery = registry.recordingSince(registry.result(id.asInt()).endMillis);
        if (recovery == 0) {
            System.err.println("No recovery was recorded after pilot run " + id + ".");
            return 2;
        }
        ExecutionTree expected = ExecutionTree.ofPilotRun(id.asInt());
        ExecutionTree actual = ExecutionTree.ofRecovery(recovery);
        if (expected == null || actual == null) {
            System.err.println("No machine has a trace of " + (expected == null ? "pilot run " + id : "the recovery")
                    + ". Traces are lost when a process starts again.");
            return 2;
        }
        System.out.println(new TreeComparison(expected, actual));
        return 0;
    }

    private static int exitCode(STATUS s) {
        return s == STATUS.SUCCESS ? 0 : 1;
    }
}
