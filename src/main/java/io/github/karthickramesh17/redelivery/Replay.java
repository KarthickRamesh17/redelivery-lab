package io.github.karthickramesh17.redelivery;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.stream.IntStream;

/**
 * Runs a short trace through a fresh synchronous fixture for each delivery order.
 * Events must be immutable. Each delivery uses the original event object.
 * Supply a new, isolated fixture every time, including fresh test doubles.
 *
 * @param <E> event type
 */
public final class Replay<E> {
    /** Upper bound on the number of original events, before duplication. */
    public static final int MAX_EVENTS = 32;

    private final List<E> events;
    private final boolean reorder;
    private final boolean batchRetries;

    private Replay(List<E> events, boolean reorder, boolean batchRetries) {
        this.events = events;
        this.reorder = reorder;
        this.batchRetries = batchRetries;
    }

    /**
     * Builds an ordered plan with a baseline, all single redeliveries that preserve
     * first-delivery order, and a replay of the entire batch.
     *
     * @param events input trace of 1 to 32 non-null events
     * @param <E> event type
     * @return immutable replay plan
     */
    public static <E> Replay<E> of(List<E> events) {
        if (events.isEmpty() || events.size() > MAX_EVENTS) {
            throw new IllegalArgumentException("Provide between 1 and " + MAX_EVENTS + " events");
        }
        return new Replay<>(List.copyOf(events), false, false);
    }

    /**
     * Also try swapping each adjacent pair, then reversing the input.
     * Use when the handler must tolerate reordered first deliveries.
     * @return new plan leaving this plan unchanged
     */
    public Replay<E> withReordering() {
        return new Replay<>(events, true, batchRetries);
    }

    /**
     * Replay each unfinished suffix after an initial pass. This models a batch whose
     * effects were saved but whose checkpoint only covered the first few records.
     * The default plan already retries the full batch and the very last record.
     * @return new plan including the remaining distinct suffixes
     */
    public Replay<E> withBatchRetries() {
        return new Replay<>(events, reorder, true);
    }

    /**
     * Executes all schedules, comparing a final observation with a supplied oracle.
     * Handler runtime exceptions become failed cases. Setup, observation and assertion
     * errors propagate so broken tests cannot be mistaken for delivery failures.
     *
     * @param fixture factory for a fresh isolated test instance
     * @param deliver handler called for each delivery
     * @param observe returns an immutable value with meaningful equality
     * @param expected expected final value, including any side-effect counts of interest
     * @param <F> fixture type
     * @param <S> snapshot type
     * @return results in deterministic order
     */
    public <F, S> Report<S> check(Supplier<F> fixture, BiConsumer<F, E> deliver,
                                  Function<F, S> observe, S expected) {
        return check(fixture, deliver, observe, expected, ignored -> {});
    }

    /**
     * As in {@link #check(Supplier, BiConsumer, Function, Object)}, with cleanup after
     * every successfully allocated fixture, even when delivery or observation fails.
     * A cleanup exception aborts the run because the next fixture might be contaminated.
     *
     * @param fixture fresh test instance
     * @param deliver synchronous handler
     * @param observe takes an immutable snapshot before cleanup
     * @param expected required final snapshot
     * @param cleanup releases the fixture or rolls back a test transaction
     * @param <F> fixture type
     * @param <S> snapshot type
     * @return results in schedule order
     */
    public <F, S> Report<S> check(Supplier<F> fixture, BiConsumer<F, E> deliver,
                                  Function<F, S> observe, S expected, Consumer<? super F> cleanup) {
        Objects.requireNonNull(cleanup, "cleanup");
        Objects.requireNonNull(fixture, "fixture");
        Objects.requireNonNull(deliver, "deliver");
        Objects.requireNonNull(observe, "observe");
        Objects.requireNonNull(expected, "expected");
        var results = new ArrayList<Report.Result<S>>();
        for (var schedule : schedules()) {
            F target = Objects.requireNonNull(fixture.get(), "fixture returned null");
            try {
                results.add(run(schedule, target, deliver, observe));
            } finally {
                cleanup.accept(target);
            }
        }
        return new Report<>(expected, results);
    }

    private <F, S> Report.Result<S> run(Schedule schedule, F target, BiConsumer<F, E> deliver,
                                        Function<F, S> observe) {
        int step = 0;
        for (int position : schedule.order()) {
            E event = events.get(position - 1);
            step++;
            try {
                deliver.accept(target, event);
            } catch (RuntimeException failure) {
                return new Report.Result<>(schedule.name(), schedule.order(), null, step, failure);
            }
        }
        S actual = Objects.requireNonNull(observe.apply(target), "snapshot returned null");
        return new Report.Result<>(schedule.name(), schedule.order(), actual, 0, null);
    }

    private record Schedule(String name, List<Integer> order) {}

    private List<Schedule> schedules() {
        int size = events.size();
        var base = IntStream.rangeClosed(1, size).boxed().toList();
        var plans = new ArrayList<Schedule>();
        plans.add(new Schedule("Original order", base));

        // One-based event numbers also equal their insertion index for an immediate retry.
        for (int event = 1; event <= size; event++) {
            for (int after = event; after <= size; after++) {
                var order = new ArrayList<>(base);
                order.add(after, event);
                String label = event == after
                        ? "Repeat #" + event + " immediately"
                        : "Repeat #" + event + " after #" + after;
                plans.add(new Schedule(label, order));
            }
        }
        if (size > 1) {
            var twice = new ArrayList<>(base);
            twice.addAll(base);
            plans.add(new Schedule("Replay entire batch", twice));
        }
        if (batchRetries) {
            for (int start = 1; start < size - 1; start++) {
                var order = new ArrayList<>(base);
                order.addAll(base.subList(start, size));
                plans.add(new Schedule("Retry batch from #" + (start + 1), order));
            }
        }
        if (reorder) {
            for (int i = 1; i < size; i++) {
                var order = new ArrayList<>(base);
                Collections.swap(order, i - 1, i);
                plans.add(new Schedule("Swap #" + i + " and #" + (i + 1), order));
            }
            if (size > 2) {
                plans.add(new Schedule("Reverse order", base.reversed()));
            }
        }
        return plans;
    }
}
