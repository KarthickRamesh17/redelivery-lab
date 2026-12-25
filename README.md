# Redelivery Lab

**Does a retried message send a second shipping email? Can a late update turn a shipped order back into a packed one?**

Redelivery Lab runs a short list of events through a Java handler in different delivery orders. It starts each run with an isolated fixture and compares the final state and any effects you choose to count against one explicit expectation. A failure gives you the exact event sequence to reproduce.

Java 21 · Dependency-free core · [Spring Boot + Kafka](spring-kafka/) · [MIT](LICENSE)

**[Try the live simulator](https://redelivery-lab.upbeatsparrow16.chatgpt.site/)** · [Shared runs](https://redelivery-lab.upbeatsparrow16.chatgpt.site/#history) · [Self-host with SQLite](web/)

Choose **Duplicate bolt shipment** and select **Run replay**. Counting the shipment twice leaves 21 bolts. Deduplicating by SKU and movement ID leaves the expected 9. Open an event to inspect the intermediate balances.

## Pick a starting point

| What you want to test | Start here |
| --- | --- |
| Browser simulation of the two Java examples | [Open the demo](https://redelivery-lab.upbeatsparrow16.chatgpt.site/) or [run locally](web/) |
| A synchronous Java handler, without Maven or a broker | [Run the core demo](#run-the-demo) |
| A Spring listener with real database writes | [Replay records in isolated transactions](spring-kafka/#test-a-spring-listener) |
| Kafka offset commits, retries and dead-letter recovery | [Run the embedded broker tests](spring-kafka/#run-the-tests) |

## Run the demo

Use a JDK 21 or newer from the project root. The first command compiles the core, runs the offline checks and builds the JAR. The demo uses fictional orders and counts emails in memory.

```sh
java Build.java
java -jar build/redelivery-lab.jar --html build/order-replay.html
```

Open `build/order-replay.html` in a browser. Expand a sequence to compare the three handlers. The report is a single file and works offline. To see terminal output alone, omit `--html` and the path.

The order moves through three snapshots. **1** is created, **2** is packed and **3** is shipped. The final state should be shipped with exactly one email.

| Handler | Passed | A failure it exposes |
| --- | ---: | --- |
| Apply every event | 5/11 | `[1, 2, 3, 3]` sends two emails. |
| Skip event IDs already processed | 9/11 | `[1, 3, 2]` finishes at packed. All three IDs are distinct. |
| Skip seen IDs and stale versions | 11/11 | All tested sequences finish at shipped with one email. |

The last strategy works for this example because every event carries the full latest state of one order. A points adjustment is different. If a newer adjustment arrives first, you still need to apply the older one once. Run the [second example](examples/LoyaltyPoints.java) to see why.

```sh
java -cp build/redelivery-lab.jar examples/LoyaltyPoints.java
```

## Test a handler

Use the JAR on the test classpath. This complete example can be saved as `PointsCheck.java` and run with `java -cp build/redelivery-lab.jar PointsCheck.java`.

```java
import io.github.karthickramesh17.redelivery.Replay;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

public class PointsCheck {
    record Credit(String id, int points) {}

    static class Wallet {
        final Set<String> seen = new HashSet<>();
        int balance;

        void receive(Credit event) {
            if (seen.add(event.id())) balance += event.points();
        }
    }

    public static void main(String[] args) {
        var credits = List.of(new Credit("A", 10), new Credit("B", 25));
        Replay.of(credits).withReordering()
              .check(Wallet::new, Wallet::receive, wallet -> wallet.balance, 35)
              .assertPassed();
    }
}
```

To reproduce a bug, remove the `if (seen.add(event.id()))` guard. The first failing order is `[1, 1, 2]` and the balance becomes 45.

### Test Spring Boot and Kafka

The optional [Spring Kafka adapter and inventory app](spring-kafka/) use the same replay engine. An example listener applies stock adjustments, rejects conflicting movement IDs and handles a failure between a database write and a Kafka offset commit. Run both commands at the repository root with Maven and JDK 21. The tests start their own broker and temporary databases.

```sh
mvn -B -ntp install
mvn -B -ntp -f spring-kafka/pom.xml verify
```

Open `spring-kafka/inventory/target/inventory-replay.html` to compare the effects of counting every delivery versus recording each movement once.

### Choose the delivery guarantee

| Plan | Schedules |
| --- | --- |
| `Replay.of(events)` | Original order, each possible placement of one repeated event after its first delivery, and one full batch replay. |
| `.withBatchRetries()` | Also retries the remaining tail after a partial checkpoint, such as `[1, 2, 3, 4, 2, 3, 4]`. |
| `.withReordering()` | Also swaps each adjacent pair in the original list and tries reverse order. |

Positions start at 1. The order `[1, 2, 1]` delivers event 1 after event 2 as well as at the start. Schedules are deterministic. The default preserves the order of first deliveries. Use reordering only when the handler is expected to handle it.

- **Input** accepts 1 to 32 non-null immutable events. A duplicate reuses the same object. The default generates `1 + n(n+1)/2` schedules plus a full batch replay when `n > 1`. Batch retries add `max(0, n-2)` more cases. Reordering adds `n-1` adjacent swaps and one reverse when `n > 2`.
- **Observation** must return a non-null immutable value with meaningful equality. The expected value is independent of the original-order run, so a broken baseline fails too.
- **Exceptions** thrown by the handler as `RuntimeException` stop that schedule. The report keeps the step and cause, then continues with a fresh fixture. Setup errors, observation errors and assertion failures propagate.
- **Cleanup** is optional. Pass a fifth argument to `check` to release each fixture after the snapshot or failure. A cleanup error stops replay.
- **Core limits** include synchronous execution and one final observation per schedule. This checks selected sequences. It does not model concurrent writes, crashes, timing, broker acknowledgements or every permutation. The demo's in-memory set is for testing. Durable idempotency across process restarts needs application-specific storage and atomicity.

## Use the results

- Call `report.assertPassed()` in a test or inspect `report.results()` and `report.failures()`.
- Save `HtmlReport.render("Points", List.of("A", "B"), Map.of("Wallet", report))` with `Files.writeString`. For comparison, use a `LinkedHashMap` of reports from the same plan and expected value. The file contains snapshot and exception text. Use sanitized test data.
- In the demo, `--check naive` and `--check dedup` return exit code 1 to show failures. `--check guarded` returns 0 on success. Comparison mode evaluates success against the guarded handler. Invalid options or output errors return 2. The HTML option replaces the named output file.

## Maven and development

The offline build uses the JDK alone. Alternatively, run `mvn verify` to create `target/redelivery-lab.jar`. Run `mvn install` to make the library available in your local Maven repository. This is a local snapshot. Add it to a consumer's test dependencies after installation.

```xml
<dependency>
  <groupId>io.github.karthickramesh17</groupId>
  <artifactId>redelivery-lab</artifactId>
  <version>0.1.0-SNAPSHOT</version>
  <scope>test</scope>
</dependency>
```

Start with the [replay engine](src/main/java/io/github/karthickramesh17/redelivery/Replay.java), the [order example](src/main/java/io/github/karthickramesh17/redelivery/OrderDemo.java) and the [contribution guide](CONTRIBUTING.md).
