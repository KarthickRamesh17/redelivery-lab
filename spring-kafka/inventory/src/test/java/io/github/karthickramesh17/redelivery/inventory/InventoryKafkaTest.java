package io.github.karthickramesh17.redelivery.inventory;

import io.github.karthickramesh17.redelivery.inventory.StockLedger.Stock;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static io.github.karthickramesh17.redelivery.inventory.InventoryApplication.*;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest(classes = {InventoryApplication.class, InventoryKafkaTest.TestFaults.class}, properties = {
        "spring.datasource.url=jdbc:h2:mem:inventory_broker_test;DB_CLOSE_DELAY=-1",
        "spring.main.banner-mode=off"
})
@EmbeddedKafka(partitions = PARTITIONS, topics = {TOPIC, DLT},
        bootstrapServersProperty = "spring.kafka.bootstrap-servers",
        brokerProperties = "group.initial.rebalance.delay.ms=0")
@DirtiesContext
@Timeout(90)
class InventoryKafkaTest {
    @Autowired KafkaTemplate<String, String> kafka;
    @Autowired EmbeddedKafkaBroker broker;
    @Autowired FaultProbe ledger;

    // Faults are confined to the test context. The packaged consumer accepts no fault flags.
    @TestConfiguration(proxyBeanMethods = false)
    static class TestFaults {
        @Bean
        @Primary
        FaultProbe faultProbe(JdbcTemplate jdbc) {
            return new FaultProbe(jdbc);
        }
    }

    static final class FaultProbe extends StockLedger {
        private final List<Boolean> persisted = new CopyOnWriteArrayList<>();
        private final AtomicInteger conflicts = new AtomicInteger();
        private final AtomicInteger unavailable = new AtomicInteger();

        FaultProbe(JdbcTemplate jdbc) { super(jdbc); }

        @Override
        boolean apply(Movement movement) {
            if (movement.sku().equals("UNAVAILABLE")) {
                unavailable.incrementAndGet();
                throw new IllegalStateException("Test database outage before write");
            }
            if (movement.sku().equals("SPRING") && movement.delta() == 99) conflicts.incrementAndGet();
            boolean inserted = super.apply(movement);
            if (movement.sku().equals("RETRY")) {
                // The insert already committed. The listener has not returned to Kafka yet.
                persisted.add(inserted);
                if (persisted.size() == 1) throw new IllegalStateException("Test failure after write");
            }
            return inserted;
        }
    }

    @Test
    void twoPublishedCopiesAtDifferentOffsetsOnlyMoveStockOnce() throws Exception {
        String delta = "{\"id\":\"delivery-1\",\"delta\":10}";
        long original = send(0, "WASHER", delta);
        long copy = send(0, "WASHER", delta);
        assertTrue(copy > original);
        long end = send(0, "WASHER", "{\"id\":\"sale-2\",\"delta\":-4}");
        awaitCommit(0, end);
        assertEquals(new Stock(6, 2), ledger.stock("WASHER"));
    }

    @Test
    void containerRetriesAfterDatabaseCommitWithoutRepeatingTheEffect() throws Exception {
        long offset = send(0, "RETRY", "{\"id\":\"delivery-2\",\"delta\":7}");
        awaitCommit(0, offset);
        assertEquals(List.of(true, false), ledger.persisted);
        assertEquals(new Stock(7, 1), ledger.stock("RETRY"));
    }

    @Test
    void badMessagesReachTheDeadLetterTopicAndThePartitionKeepsMoving() throws Exception {
        String bad = "{invalid";
        String changed = "{\"id\":\"delivery-3\",\"delta\":99}";
        String unavailable = "{\"id\":\"delivery-4\",\"delta\":2}";
        send(1, "SPRING", "{\"id\":\"delivery-3\",\"delta\":8}");
        long malformed = send(1, "BROKEN", bad);
        long conflict = send(1, "SPRING", changed);
        long outage = send(1, "UNAVAILABLE", unavailable);
        long end = send(1, "SPRING", "{\"id\":\"sale-5\",\"delta\":-1}");
        awaitCommit(1, end);

        assertEquals(1, ledger.conflicts.get());
        assertEquals(3, ledger.unavailable.get());
        assertEquals(new Stock(0, 0), ledger.stock("BROKEN"));
        assertEquals(new Stock(0, 0), ledger.stock("UNAVAILABLE"));
        assertEquals(new Stock(7, 2), ledger.stock("SPRING"));
        var failed = deadLetters(1);
        assertEquals(List.of("BROKEN", "SPRING", "UNAVAILABLE"),
                failed.stream().map(ConsumerRecord::key).toList());
        assertEquals(List.of(bad, changed, unavailable), failed.stream().map(ConsumerRecord::value).toList());
        assertEquals(List.of(malformed, conflict, outage), failed.stream().map(r -> ByteBuffer.wrap(
                r.headers().lastHeader(KafkaHeaders.DLT_ORIGINAL_OFFSET).value()).getLong()).toList());
    }

    private long send(int partition, String sku, String value) throws Exception {
        return kafka.send(TOPIC, partition, sku, value).get(20, TimeUnit.SECONDS)
                .getRecordMetadata().offset();
    }

    // Wait for the actual group checkpoint. A database row alone could be visible before retry.
    private void awaitCommit(int partition, long lastOffset) {
        var tp = new TopicPartition(TOPIC, partition);
        try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG,
                broker.getBrokersAsString()))) {
            await().alias("commit past " + tp + " offset " + lastOffset)
                    .atMost(Duration.ofSeconds(35)).until(() -> {
                        var offset = admin.listConsumerGroupOffsets(GROUP)
                                .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS).get(tp);
                        return offset != null && offset.offset() > lastOffset;
                    });
        }
    }

    private List<ConsumerRecord<String, String>> deadLetters(int partition) {
        var tp = new TopicPartition(DLT, partition);
        var records = new ArrayList<ConsumerRecord<String, String>>();
        Map<String, Object> props = Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        try (var reader = new KafkaConsumer<>(props, new StringDeserializer(), new StringDeserializer())) {
            reader.assign(List.of(tp));
            reader.seek(tp, 0);
            long end = reader.endOffsets(List.of(tp), Duration.ofSeconds(10)).get(tp);
            await().alias("read recovered records").pollInSameThread().atMost(Duration.ofSeconds(15)).until(() -> {
                reader.poll(Duration.ofMillis(250)).forEach(records::add);
                return reader.position(tp, Duration.ofSeconds(2)) >= end;
            });
        }
        return records;
    }
}
