package org.pilot;

import java.util.function.Predicate;

/**
 * The limits of a pilot run. The defaults are the settings pilot.timeout.ms, pilot.error.grace.ms
 * and pilot.max.threads. Immutable; the methods return a changed copy.
 */
public final class Policy {
    private final long timeBudgetMillis;
    private final long errorGraceMillis;
    private final int maxThreads;
    private final Predicate<Observation> stopCondition;

    private Policy(long timeBudgetMillis, long errorGraceMillis, int maxThreads, Predicate<Observation> stopCondition) {
        if (timeBudgetMillis <= 0 || errorGraceMillis < 0 || maxThreads <= 0) {
            throw new IllegalArgumentException("time budget " + timeBudgetMillis + " ms, error grace "
                    + errorGraceMillis + " ms, " + maxThreads + " threads");
        }
        this.timeBudgetMillis = timeBudgetMillis;
        this.errorGraceMillis = errorGraceMillis;
        this.maxThreads = maxThreads;
        this.stopCondition = stopCondition;
    }

    public static Policy defaults() {
        return new Policy(PilotConfig.timeoutMillis(), PilotConfig.errorGraceMillis(), PilotConfig.maxThreads(), null);
    }

    /** The run ends with TIMEOUT after this time. */
    public Policy timeBudget(long millis) {
        return new Policy(millis, errorGraceMillis, maxThreads, stopCondition);
    }

    /** How long the run goes on after its first error, to collect related ones. */
    public Policy errorGrace(long millis) {
        return new Policy(timeBudgetMillis, millis, maxThreads, stopCondition);
    }

    /** Maximum number of concurrent phantom threads and tasks on one machine. With more, the run is aborted. */
    public Policy maxThreads(int threads) {
        return new Policy(timeBudgetMillis, errorGraceMillis, threads, stopCondition);
    }

    /** The run is aborted at the first observation, on any machine, for which this is true. */
    public Policy stopWhen(Predicate<Observation> condition) {
        return new Policy(timeBudgetMillis, errorGraceMillis, maxThreads,
                stopCondition == null ? condition : stopCondition.or(condition));
    }

    public long timeBudgetMillis() {
        return timeBudgetMillis;
    }

    public long errorGraceMillis() {
        return errorGraceMillis;
    }

    public int maxThreads() {
        return maxThreads;
    }

    /**
     * Null if there is none. Evaluated in the process where the run was started, and not available in
     * others.
     */
    Predicate<Observation> stopCondition() {
        return stopCondition;
    }

    /** Encodes the limits for the registry, from which all processes read them. */
    @Override
    public String toString() {
        return timeBudgetMillis + "," + errorGraceMillis + "," + maxThreads;
    }

    public static Policy parse(String s) {
        if (s == null || s.isEmpty()) {
            return defaults();
        }
        String[] v = s.split(",");
        return new Policy(Long.parseLong(v[0]), Long.parseLong(v[1]), Integer.parseInt(v[2]), null);
    }
}
