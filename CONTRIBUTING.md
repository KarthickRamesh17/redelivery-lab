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
- Run `java Build.java` and both examples in the README. Keep tests independent of network services, real queues and clocks.
- Describe the user-visible change and any trade-offs in your pull request. Please keep unrelated changes separate.

## Ideas to explore

- Add a small inventory example that checks separate state for two product IDs.
- Design an opt-in schedule for retrying only a suffix of a batch. Explain which current schedules miss the failure and keep the number of extra schedules bounded.
- Add an exporter for JUnit XML with correct escaping and a regression test for a handler that throws.

Contributions use the [MIT license](LICENSE).
