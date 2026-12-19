package io.github.karthickramesh17.redelivery.kafka;

import io.github.karthickramesh17.redelivery.Replay;
import io.github.karthickramesh17.redelivery.Report;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.support.DefaultTransactionDefinition;

import java.util.List;
import java.util.Objects;
import java.util.function.BiConsumer;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * Synchronous replay of deserialized Kafka records. Every delivery gets its own
 * record, headers and byte arrays. Other keys and values must be immutable.
 * The adapter neither starts a broker nor performs consumer group operations.
 *
 * @param <K> Kafka key type
 * @param <V> Kafka value type
 */
public final class KafkaReplay<K, V> {
    private final Replay<ConsumerRecord<K, V>> plan;

    private KafkaReplay(Replay<ConsumerRecord<K, V>> plan) {
        this.plan = plan;
    }

    /**
     * Snapshot the trace now, before a listener can mutate its headers.
     * @param records ordered trace of 1 to 32 records, including any tombstones
     * @param <K> Kafka key type
     * @param <V> Kafka value type
     * @return plan covering baseline, single redeliveries and full replay
     */
    public static <K, V> KafkaReplay<K, V> of(List<ConsumerRecord<K, V>> records) {
        if (records.isEmpty() || records.size() > Replay.MAX_EVENTS) {
            throw new IllegalArgumentException("Provide between 1 and " + Replay.MAX_EVENTS + " records");
        }
        return new KafkaReplay<>(Replay.of(records.stream().map(KafkaReplay::copy).toList()));
    }

    /**
     * Replay the uncommitted tail after each possible partial checkpoint.
     * @return a new plan retaining the other options
     */
    public KafkaReplay<K, V> withBatchRetries() {
        return new KafkaReplay<>(plan.withBatchRetries());
    }

    /**
     * Exercise late business events with adjacent swaps and reverse order.
     * These are injected application scenarios, independent of partition guarantees.
     * @return a new plan retaining the other options
     */
    public KafkaReplay<K, V> withReordering() {
        return new KafkaReplay<>(plan.withReordering());
    }

    /**
     * Replay into fresh fixtures, for example a listener using a recording gateway.
     * @param fixture creates isolated state for each schedule
     * @param deliver handler taking the fixture and a private copy of a record
     * @param observe immutable observation of that fixture
     * @param expected expected outcome
     * @param <F> fixture type
     * @param <S> snapshot type
     * @return all results, including handler failures
     */
    public <F, S> Report<S> check(Supplier<F> fixture, BiConsumer<F, ConsumerRecord<K, V>> deliver,
                                  Function<F, S> observe, S expected) {
        Objects.requireNonNull(deliver, "deliver");
        return plan.check(fixture, (target, record) -> deliver.accept(target, copy(record)), observe, expected);
    }

    /**
     * Invoke a stateless Spring listener in a new rollback-only test scope per schedule.
     * The observation runs inside the same transaction. Only synchronous work that
     * participates in this transaction is isolated. Never pass a production resource.
     *
     * @param transactions transaction manager for the test store
     * @param listener record listener or a reference to a Kafka listener method
     * @param observe reads an immutable result before rollback
     * @param expected expected outcome
     * @param <S> snapshot type
     * @return all results after successful cleanup
     */
    public <S> Report<S> checkInTransaction(PlatformTransactionManager transactions,
                                             MessageListener<K, V> listener,
                                             Supplier<S> observe, S expected) {
        Objects.requireNonNull(transactions, "transactions");
        Objects.requireNonNull(listener, "listener");
        Objects.requireNonNull(observe, "observe");
        var definition = new DefaultTransactionDefinition(TransactionDefinition.PROPAGATION_REQUIRES_NEW);
        return plan.check(() -> transactions.getTransaction(definition),
                (tx, record) -> listener.onMessage(copy(record)),
                tx -> observe.get(), expected, transactions::rollback);
    }

    private static <K, V> ConsumerRecord<K, V> copy(ConsumerRecord<K, V> record) {
        var headers = new RecordHeaders();
        for (var header : record.headers()) {
            byte[] value = header.value();
            headers.add(header.key(), value == null ? null : value.clone());
        }
        return new ConsumerRecord<>(record.topic(), record.partition(), record.offset(), record.timestamp(),
                record.timestampType(), record.serializedKeySize(), record.serializedValueSize(),
                copyBytes(record.key()), copyBytes(record.value()), headers,
                record.leaderEpoch(), record.deliveryCount());
    }

    @SuppressWarnings("unchecked") // A byte array clone has exactly the same runtime type.
    private static <T> T copyBytes(T value) {
        return value instanceof byte[] bytes ? (T) bytes.clone() : value;
    }
}
