package io.github.karthickramesh17.redelivery;

import java.util.List;
import java.util.Objects;

/**
 * Outcomes from a replay, compared against the same expected snapshot.
 * @param <S> immutable snapshot type
 * @param expected application's expected final snapshot
 * @param results one entry per schedule, starting with the original order
 */
public record Report<S>(S expected, List<Result<S>> results) {
    /** Copies the result list to protect the report from subsequent changes. */
    public Report {
        Objects.requireNonNull(expected, "expected");
        results = List.copyOf(results);
        if (results.isEmpty()) throw new IllegalArgumentException("No results");
    }

    /**
     * One execution. A handler exception terminates that execution early.
     * @param <S> snapshot type
     * @param name scenario name
     * @param order planned delivery positions, numbered from one
     * @param actual final observation, absent when the handler threw
     * @param failedStep one-based delivery step that threw, or zero
     * @param error handler exception, or null for a completed run
     */
    public record Result<S>(String name, List<Integer> order, S actual,
                            int failedStep, RuntimeException error) {
        /** Takes a defensive copy of the planned sequence. */
        public Result {
            Objects.requireNonNull(name, "name");
            order = List.copyOf(order);
            if (order.isEmpty() || order.stream().anyMatch(i -> i < 1)) {
                throw new IllegalArgumentException("Use positive event positions");
            }
            if (error == null) {
                Objects.requireNonNull(actual, "actual");
                if (failedStep != 0) throw new IllegalArgumentException("Unexpected failed step");
            } else if (actual != null || failedStep < 1 || failedStep > order.size()) {
                throw new IllegalArgumentException("Inconsistent handler failure");
            }
        }

        /**
         * Formats the outcome for a human-readable report.
         * @return observed value or exception with the failing delivery step
         */
        public String observation() {
            return error == null ? actual.toString() : "Step " + failedStep + " threw " + error;
        }
    }

    /**
     * Compares a result with the expected snapshot.
     * @param result result from this report
     * @return true if the handler completed and the snapshot equals the oracle
     */
    public boolean passed(Result<S> result) {
        return result.error() == null && expected.equals(result.actual());
    }

    /**
     * Counts either kind of failure.
     * @return count of failed scenarios, including exceptions
     */
    public long failures() {
        return results.stream().filter(r -> !passed(r)).count();
    }

    /**
     * Use from a unit test. Shows the first counterexample and preserves its cause.
     * @throws AssertionError when at least one schedule fails
     */
    public void assertPassed() {
        for (Result<S> result : results) {
            if (!passed(result)) {
                throw new AssertionError(failures() + "/" + results.size() + " failed. "
                        + result.name() + " " + result.order() + " expected " + expected
                        + ", observed " + result.observation(), result.error());
            }
        }
    }
}
