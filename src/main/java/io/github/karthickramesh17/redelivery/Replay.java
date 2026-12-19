package io.github.karthickramesh17.redelivery;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.function.BiConsumer;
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

    private Replay(List<E> events, boolean reorder) {
        this.events = events;
        this.reorder = reorder;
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
        return new Replay<>(List.copyOf(events), false);
    }

    /**
     * Also try swapping each adjacent pair, then reversing the input.
     * Use when the handler must tolerate reordered first deliveries.
     * @return new plan leaving this plan unchanged
     */
    public Replay<E> withReordering() {
        return new Replay<>(events, true);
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
        Objects.requireNonNull(fixture, "fixture");
        Objects.requireNonNull(deliver, "deliver");
        Objects.requireNonNull(observe, "observe");
        Objects.requireNonNull(expected, "expected");
        var results = new ArrayList<Report.Result<S>>();
        for (var schedule : schedules()) {
            F target = Objects.requireNonNull(fixture.get(), "fixture returned null");
            int completed = 0;
            RuntimeException failure = null;
            for (int position : schedule.order()) {
                E event = events.get(position - 1);
                try {
                    deliver.accept(target, event);
                } catch (RuntimeException ex) {
                    failure = ex;
                    break;
                }
                completed++;
            }
            if (failure != null) {
                results.add(new Report.Result<>(schedule.name(), schedule.order(), null, completed + 1, failure));
            } else {
                S actual = Objects.requireNonNull(observe.apply(target), "snapshot returned null");
                results.add(new Report.Result<>(schedule.name(), schedule.order(), actual, 0, null));
            }
        }
        return new Report<>(expected, results);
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
