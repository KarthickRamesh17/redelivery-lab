package io.github.karthickramesh17.redelivery.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class KafkaReplayTest {
    @Test
    void preservesOriginalMetadataAndCopiesMutableFieldsOnEveryDelivery() {
        var headers = new RecordHeaders();
        headers.add("trace", new byte[]{1}).add("trace", new byte[]{2}).add("empty", null);
        var source = new ConsumerRecord<>("stock", 3, 42L, 1000L, TimestampType.CREATE_TIME, 1, 1,
                new byte[]{5}, new byte[]{9}, headers, Optional.of(4), Optional.of((short) 2));
        var plan = KafkaReplay.of(List.of(source));
        source.key()[0] = 0;
        source.value()[0] = 0;
        headers.lastHeader("trace").value()[0] = 0;
        headers.remove("empty");

        var result = plan.check(Object::new, (fixture, r) -> {
            assertEquals("stock", r.topic());
            assertEquals(3, r.partition());
            assertEquals(42L, r.offset());
            assertEquals(1000L, r.timestamp());
            assertEquals(TimestampType.CREATE_TIME, r.timestampType());
            assertEquals(1, r.serializedKeySize());
            assertEquals(1, r.serializedValueSize());
            assertEquals(Optional.of(4), r.leaderEpoch());
            assertEquals(Optional.of((short) 2), r.deliveryCount());
            assertEquals(5, r.key()[0]);
            assertEquals(9, r.value()[0]);
            assertEquals(3, r.headers().toArray().length);
            assertEquals(1, r.headers().toArray()[0].value()[0]);
            assertEquals(2, r.headers().lastHeader("trace").value()[0]);
            assertNull(r.headers().lastHeader("empty").value());
            r.key()[0]++;
            r.value()[0]++;
            r.headers().lastHeader("trace").value()[0]++;
            r.headers().remove("trace");
        }, ignored -> true, true);
        result.assertPassed();
        assertEquals(2, result.results().size());
    }

    @Test
    void preservesTombstonesAndNullKeys() {
        var tombstone = new ConsumerRecord<String, String>("catalog", 0, 12, "SKU-1", null);
        var noKey = new ConsumerRecord<String, String>("catalog", 0, 13, null, "heartbeat");
        KafkaReplay.of(List.of(tombstone, noKey)).check(HashSet<String>::new, (seen, r) -> {
            if (r.offset() == 12) {
                assertNull(r.value());
                seen.add(r.key());
            } else {
                assertNull(r.key());
                seen.add(r.value());
            }
        }, HashSet::size, 2).assertPassed();
    }

    @Test
    void distinguishesRedeliveryFromASecondPublicationAtANewOffset() {
        var records = List.of(new ConsumerRecord<>("stock", 0, 12, "A", "M1"),
                new ConsumerRecord<>("stock", 0, 13, "A", "M1"));
        var plan = KafkaReplay.of(records);
        var byOffset = plan.check(HashSet<Long>::new,
                (seen, r) -> seen.add(r.offset()), HashSet::size, 1);
        assertEquals(5, byOffset.failures());
        plan.check(HashSet<String>::new,
                (seen, r) -> seen.add(r.value()), HashSet::size, 1).assertPassed();
    }

    @Test
    void retriesUncommittedTailWithoutRenumberingOffsets() {
        var input = List.of(new ConsumerRecord<>("stock", 0, 20, "A", "M1"),
                new ConsumerRecord<>("stock", 0, 24, "B", "M2"),
                new ConsumerRecord<>("stock", 0, 25, "A", "M3"));
        var report = KafkaReplay.of(input).withBatchRetries().check(ArrayList<Long>::new,
                (seen, r) -> seen.add(r.offset()), List::copyOf, List.of(20L, 24L, 25L));
        assertEquals(List.of(20L, 24L, 25L, 24L, 25L), report.results().getLast().actual());
    }
}
