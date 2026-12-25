# Redelivery Lab on the web

[Simulator](https://redelivery-lab.upbeatsparrow16.chatgpt.site/) · [Saved runs](https://redelivery-lab.upbeatsparrow16.chatgpt.site/#history) · [Java library](../README.md) · [Spring Kafka example](../spring-kafka/)

Try a duplicate shipment, a late order update or a partially retried batch. Click a parcel to inspect that step. Click it again for the final result. **Copy link** shares a specific delivery order without saving anything. **Run replay** plays the sequence and stores the result in shared history.

The simulator implements the two Java examples in JavaScript. CI compares every final observation and pass/fail verdict against fresh Java reports for 18 inventory and 11 order sequences. Run the [broker tests](../spring-kafka/#run-the-tests) for Kafka offsets, retries and dead-letter handling.

## Run locally

Use Node.js 24 or newer. The standalone server uses only built-in modules. Run these commands from the repository root.

```sh
node --test web/test.mjs
node web/server.mjs
```

Open [localhost](http://127.0.0.1:8080). The server binds to the loopback interface. Set `PORT` to change the port or `REPLAY_DB` to choose a dedicated SQLite file. The default file is `replays.sqlite` in the current working directory. Keep the file to preserve history across restarts. Use an HTTPS reverse proxy with request limits if exposing this server publicly.

## Storage

The [portable server](server.mjs) uses SQLite. The public site uses managed Cloudflare D1 through a [small adapter](app/api/replays/route.ts). Both use the same [SQL migration](drizzle/0000_spicy_turbo.sql), [HTTP handler](lab/api.mjs), [replay engine](lab/replay.mjs) and [UI](lab/index.html). The application and schema are available under [MIT](../LICENSE). A cloud account is optional for self-hosting.

**Saved runs are public.** Each built-in scenario and sequence occupies one row. The server accepts only two identifiers, computes the outcome and records the latest result, the number of completed saves and a timestamp. Neither a visitor identifier nor a custom event payload is stored in this table. Repeated submissions update a single row atomically. At most 29 distinct rows can be created through this API. Counts include repeated button presses and retries.

## API

```sh
curl -s http://127.0.0.1:8080/api/replays
curl -s http://127.0.0.1:8080/api/replays \
  -H 'Content-Type: application/json' \
  -d '{"scenario":"inventory","sequence":"11234"}'
```

`GET` returns the shared history in descending save time. `POST` accepts one supported preset and returns the saved row. The digits in `sequence` refer to one-based input positions. For example, `11234` delivers event 1 twice before events 2, 3 and 4. The request is limited to 256 bytes.

| Field | Meaning |
| --- | --- |
| `scenario` | `inventory` or `orders` |
| `sequence` | One of the built-in delivery orders |
| `result` | A list of handler results in UI order. Each item contains `passed` and `values`. |
| `runs` | Number of times this preset has been saved |
| `saved_at` | Latest save time in milliseconds since the Unix epoch |

Inventory values contain bolt count, nut count, bolt movements and nut movements. Order values contain stage number (1 created, 2 packed, 3 shipped) and email count. All input events are fictional. No email is sent.

## Verify the Java examples

From the repository root with Java 21, Maven and Node.js 24 installed, run the following commands.

```sh
java Build.java
java -jar build/redelivery-lab.jar --html build/order-replay.html
mvn -B -ntp install
mvn -B -ntp -f spring-kafka/pom.xml verify
node web/verify-reports.mjs build/order-replay.html spring-kafka/inventory/target/inventory-replay.html
```
