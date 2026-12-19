package io.github.karthickramesh17.redelivery.inventory;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.ObjectReader;

@Component
class InventoryListener {
    private static final Logger LOG = LoggerFactory.getLogger(InventoryListener.class);
    private final ObjectReader reader;
    private final StockLedger ledger;

    InventoryListener(ObjectMapper mapper, StockLedger ledger) {
        this.reader = mapper.reader()
                .with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        this.ledger = ledger;
    }

    @KafkaListener(topics = InventoryApplication.TOPIC, groupId = InventoryApplication.GROUP)
    public void receive(ConsumerRecord<String, String> record) {
        Movement movement = parse(record);
        boolean inserted = ledger.apply(movement);
        LOG.info("{} movement {} for {} at partition {} offset {}",
                inserted ? "Applied" : "Ignored duplicate", movement.id(), movement.sku(),
                record.partition(), record.offset());
    }

    Movement parse(ConsumerRecord<String, String> record) {
        if (record.value() == null) throw new InvalidMovement("A stock movement cannot be a tombstone");
        JsonNode body;
        try {
            body = reader.readTree(record.value());
        } catch (JacksonException malformed) {
            throw new InvalidMovement("Expected a single JSON object");
        }
        if (body == null || !body.isObject() || !body.path("id").isString()
                || !body.path("delta").isInt()) {
            throw new InvalidMovement("Expected a string id and a signed 32-bit integer delta");
        }
        return new Movement(record.key(), body.get("id").stringValue(), body.get("delta").intValue());
    }
}
