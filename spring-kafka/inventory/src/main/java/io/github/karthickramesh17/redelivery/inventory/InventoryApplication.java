package io.github.karthickramesh17.redelivery.inventory;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.TopicPartition;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@SpringBootApplication
public class InventoryApplication {
    static final String TOPIC = "redelivery.inventory.v1";
    static final String DLT = "redelivery.inventory.v1.dlt";
    static final String GROUP = "redelivery-inventory-demo-v1";
    static final int PARTITIONS = 2;

    public static void main(String[] args) {
        SpringApplication.run(InventoryApplication.class, args);
    }

    @Bean
    NewTopic movements() {
        return TopicBuilder.name(TOPIC).partitions(PARTITIONS).replicas(1).build();
    }

    @Bean
    NewTopic deadLetters() {
        return TopicBuilder.name(DLT).partitions(PARTITIONS).replicas(1).build();
    }

    @Bean
    DefaultErrorHandler movementErrors(KafkaTemplate<String, String> template) {
        var recoverer = new DeadLetterPublishingRecoverer(template,
                (record, error) -> new TopicPartition(DLT, record.partition()));
        // A failed DLT send must not be mistaken for successful recovery.
        recoverer.setFailIfSendResultIsError(true);
        var handler = new DefaultErrorHandler(recoverer, new FixedBackOff(100L, 2L));
        handler.addNotRetryableExceptions(InvalidMovement.class);
        return handler;
    }
}
