# Replay a Spring Kafka inventory consumer

A shipment adds **12 bolts**. A sale removes **3**. If the shipment arrives twice, counting every message leaves 21 bolts on the shelf. The right balance is **9**, even if the second copy arrives at a different Kafka offset.

This project includes a [test adapter](adapter/src/main/java/io/github/karthickramesh17/redelivery/kafka/KafkaReplay.java) and a [runnable Spring Boot service](inventory/src/main/java/io/github/karthickramesh17/redelivery/inventory/InventoryApplication.java). The service uses the adapter only in tests. The [core library](../README.md) still runs with the JDK alone.

## Run the tests

Start at the repository root with JDK 21 and Maven 3.9+. Maven downloads dependencies on the first run. The tests start an embedded Kafka broker and use temporary H2 databases. They need no running Kafka cluster, Docker daemon or cloud account.

```sh
mvn -B -ntp install
mvn -B -ntp -f spring-kafka/pom.xml verify
```

The first command installs the core snapshot locally. Repeat it when the core changes. The second builds the adapter and the example application.

Open **`spring-kafka/inventory/target/inventory-replay.html`**. Expand **Retry batch from #2** to see what happens after only the first event was checkpointed. On GitHub, open a successful **Verify** run and download the **inventory-replay** artifact.

| Product | Original movements | Final stock | Unique movements |
| --- | --- | ---: | ---: |
| BOLT | Shipment +12, sale −3 | 9 | 2 |
| NUT | Shipment +6, return +2 | 8 | 2 |

Both products share the shipment ID. The input spans two partitions with overlapping offset numbers. A unique key on the movement ID alone would lose one product. An offset alone also fails when the producer publishes a second copy.

### What the tests cover

| Failure | What is verified | Test |
| --- | --- | --- |
| Immediate, delayed or batch duplicates and late adjustments | The ledger passes 18 delivery sequences. The deliberately naive implementation fails 13. | [Replay comparison](inventory/src/test/java/io/github/karthickramesh17/redelivery/inventory/InventoryReplayTest.java) |
| Two threads receiving the same movement at once | One insertion succeeds and one is treated as a duplicate. Stock changes only once. | Same replay suite |
| Reopening the database | A previously applied movement stays applied after the H2 file closes and reopens. | Same replay suite |
| Two publications at different offsets | Both records are consumed. The movement changes stock once. | [Embedded Kafka](inventory/src/test/java/io/github/karthickramesh17/redelivery/inventory/InventoryKafkaTest.java) |
| Failure after the SQL insert | The first call inserts a row and throws. The container retries, the insert becomes a no-op, and the group commits the offset. | Embedded Kafka |
| Malformed JSON, conflicting delta or persistent outage | Rejected messages reach the dead-letter partition with original keys, values and source offsets. A valid follow-up event still succeeds. | Embedded Kafka |
| A listener edits a header or byte array | Every replay gets independent bytes, including duplicate and null-valued headers. | [Adapter tests](adapter/src/test/java/io/github/karthickramesh17/redelivery/kafka/KafkaReplayTest.java) |

## Test a Spring listener

To install the adapter for another local Maven project, run `mvn -f spring-kafka/pom.xml -pl adapter -am install` after installing the core. Add this test dependency to a compatible Spring Boot 4.1 project using Kafka clients 4.x.

```xml
<dependency>
  <groupId>io.github.karthickramesh17</groupId>
  <artifactId>redelivery-lab-spring-kafka</artifactId>
  <version>0.1.0-SNAPSHOT</version>
  <scope>test</scope>
</dependency>
```

Here `listener` is the stateless [inventory listener](inventory/src/main/java/io/github/karthickramesh17/redelivery/inventory/InventoryListener.java), `transactions` is the transaction manager for an isolated test database and `ledger` reads from that same database. The example starts with no rows for BOLT.

```java
import io.github.karthickramesh17.redelivery.kafka.KafkaReplay;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import java.util.List;

// Inside a test
var records = List.of(
    new ConsumerRecord<>("redelivery.inventory.v1", 0, 40L, "BOLT",
        "{\"id\":\"shipment-1\",\"delta\":12}"),
    new ConsumerRecord<>("redelivery.inventory.v1", 0, 41L, "BOLT",
        "{\"id\":\"sale-2\",\"delta\":-3}"));

KafkaReplay.of(records).withReordering()
    .checkInTransaction(transactions, listener::receive,
        () -> ledger.stock("BOLT"), new StockLedger.Stock(9, 2))
    .assertPassed();
```

Each sequence opens its own Spring transaction, calls the method synchronously, takes a snapshot and rolls back in a `finally` block. Use a test transaction manager that supports `REQUIRES_NEW`. An outer test transaction is suspended, so commit baseline fixtures before starting. Only database work that joins the replay transaction rolls back. Replace external calls, separate transactions, background jobs and real outbound producers with test doubles. Use `check(fixtureFactory, handler, observer, expected)` for independent in-memory fixtures.

### Delivery semantics

- Repeating a record retains its topic, partition, offset, timestamp, serialized sizes, leader epoch and delivery count. To model producer duplication, supply another record with the same business ID at a different offset.
- Headers and `byte[]` keys and values are copied at capture and on every delivery. Other key and value types must be immutable. Tombstones are preserved. The inventory handler rejects tombstones because the example expects adjustments.
- `withBatchRetries()` replays each remaining suffix of the supplied trace after a partial checkpoint. For a specific partition checkpoint, supply that partition's trace. The adapter does not simulate an independent offset vector across partitions.
- `withReordering()` injects late arrivals into the application. Kafka preserves log order within a partition. Direct method calls skip the listener container, serialization, retry handler and offset commits. The broker suite covers those separately.

## Run the packaged consumer locally

For an automated run with Docker, Bash and port 9092 free, run this command from the root after the tests.

```sh
bash spring-kafka/smoke.sh
```

The [smoke test](smoke.sh) starts a disposable broker on loopback, runs the packaged JAR against a temporary H2 file and verifies both the consumer logs and the rejected record. It stops the test processes and removes its temporary files on exit.

### Step through the same example by hand

Use the following commands from the project root after building the example. The manual run keeps the H2 file across restarts. Use fresh movement IDs if you have already used this database.

**Terminal 1** starts the broker.

```sh
docker run --rm --name redelivery-kafka -p 127.0.0.1:9092:9092 apache/kafka:4.2.2
```

**Terminal 2** runs the consumer. Wait for partition assignment before sending messages.

```sh
java -jar spring-kafka/inventory/target/inventory-example.jar --spring.kafka.bootstrap-servers=localhost:9092
```

**Terminal 3** sends one duplicate and one conflicting movement using a POSIX shell.

```sh
docker exec -i redelivery-kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:9092 --topic redelivery.inventory.v1 \
  --reader-property parse.key=true --reader-property 'key.separator=|' <<'EVENTS'
BOLT|{"id":"shipment-1","delta":12}
BOLT|{"id":"shipment-1","delta":12}
BOLT|{"id":"shipment-1","delta":99}
BOLT|{"id":"sale-2","delta":-3}
EVENTS
```

Expect two applied movements and one ignored duplicate in the consumer logs. Read the conflicting record from the dead-letter topic.

```sh
docker exec redelivery-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 --topic redelivery.inventory.v1.dlt \
  --from-beginning --max-messages 1 --timeout-ms 15000 --formatter-property print.key=true
```

Stop the consumer with Ctrl+C. Run `docker stop redelivery-kafka` to stop the disposable broker. The local database at `data/redelivery-inventory.mv.db` survives a restart.

### Contract and limits

The Kafka key is the SKU. Each value is a JSON object with a string `id` and nonzero signed 32-bit integer `delta`. SKU and ID accept 1–64 letters, digits, dots, underscores or hyphens. The service sums movements and allows a temporary negative quantity when a sale arrives before a shipment. It does not authorize reservations.

The [ledger](inventory/src/main/java/io/github/karthickramesh17/redelivery/inventory/StockLedger.java) uses one append-only insert keyed by `(sku, movement_id)`. An identical repeat is ignored. Changing the quantity for the same key is an input error. The H2 implementation can query the original row after a duplicate-key violation. Adapt that SQL strategy when moving to databases that abort a transaction on constraint errors.

The consumer commits offsets per record. Invalid inputs go directly to the dead-letter topic. Retryable failures get two retries 100 ms apart before recovery. Recovery checks that the broker accepted the dead-letter message. A crash between publication and offset commit can still duplicate that message.

The two topics use two partitions and one replica for local development. H2 is a single-process file store. Multiple service replicas need shared durable storage. The example makes the database effect idempotent and makes no exactly-once guarantee for email, HTTP calls or other external effects.
