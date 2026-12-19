# Contributing to Redelivery Lab

A useful first contribution is a small trace that catches a real bug. Please use fictional events and scrub all IDs, customer details and proprietary information.

## Reproduce a failure

1. Copy [the points example](examples/LoyaltyPoints.java) and adapt the event type and handler.
2. Define the expected final state before running the plan. Include counts for observable effects, such as sent messages.
3. Run `java Build.java`. Run your example with `java -cp build/redelivery-lab.jar examples/LoyaltyPoints.java`, changing the filename as needed.
4. For an issue, include the JDK version, smallest trace, expected state, actual state and failing one-based sequence. Mention whether first deliveries can arrive out of order.

## Submit changes

- Keep the core synchronous, deterministic and free of runtime dependencies.
- Add a regression check to [Checks.java](src/test/java/io/github/karthickramesh17/redelivery/Checks.java). For a fix, confirm it fails before the change.
- Run `java Build.java` and both core demos in the README. Keep the core independent of network services, queues and clocks.
- For Spring or Kafka changes, run `mvn install` at the root and `mvn -f spring-kafka/pom.xml verify`. Broker tests must use the disposable embedded cluster and isolated data. Assert observable outcomes and consumer group offsets with a deadline. Avoid fixed sleeps.
- Describe the user-visible change and any trade-offs in your pull request. Please keep unrelated changes separate.

## Ideas to explore

- Add a consumer example that records events with an outbox and checks pending notifications.
- Explore partition-aware retries that respect separate checkpoints for each partition. Keep the extra schedules bounded and explain which failures they cover.
- Add an exporter for JUnit XML with correct escaping and a regression test for a handler that throws.

Contributions use the [MIT license](LICENSE).
