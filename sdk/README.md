# Kotlin SDK quick start

**New to Pillion?** Start with the [orders example](../examples/orders/README.md). It runs the published SDK and sidecar on your computer.

## Build and test it yourself

Run the sample with Docker Desktop in Linux container mode. From the repository root in PowerShell, run

```powershell
.\sdk\test.ps1
```

This creates an isolated local Kafka broker, generates the v1 bindings, builds the SDK, runs its tests and publishes to a Maven directory **inside the build**. A separate Kotlin application resolves that artifact, then runs alongside the Go engine on loopback. A Go client verifies the records independently. No workstation JDK, Spring context, Kafka credentials or external Maven publication is needed. The first build needs access to container images, Go modules and JVM dependencies.

The log is `sdk/build/test.log`. Look for `M4_KOTLIN_OK`, `M4_GO_OK`, `LIFECYCLE_OK` and `M4_SDK_OK`. The [restart fixture](sample/src/main/kotlin/Lifecycle.kt) keeps two subscriptions in one JVM while the sidecar stops gracefully and then crashes. Allow time for Kafka to release the lost group member. A successful run exports the SDK to `sdk/build/maven`. This path is ignored by Git. The wrapper runs `.\sdk\verify.ps1` to check the artifact files and compare the packaged Kotlin sources with the checkout. Run that check separately to detect a stale build. Rebuild after changing the schema. Local builds use the version `0.1.0-SNAPSHOT`.

The [compatibility test](../docs/evidence/compatibility.md) runs a separate JVM with the Apache Kafka client and a seven-partition topic. Look for five `COMPAT_PHASE_OK` lines, `JVM_CONTROL_OK` and `PARTITION_OK`. Keep the complete writer set when rolling back a reader. Check whether the old application can safely ignore newly added fields.

## Use the library

Releases are on Maven Central. The API can still change between alpha versions.

```kotlin
repositories {
    mavenCentral()
}
dependencies {
    implementation("io.github.trydalv:pillion-kotlin:0.1.0-alpha.6")
}
```

To try a local build instead, point Gradle at the exported repository. Adjust the path relative to your own build.

```kotlin
repositories {
    maven { url = uri("../sdk/build/maven") }
    mavenCentral()
}
dependencies {
    implementation("io.github.trydalv:pillion-kotlin:0.1.0-SNAPSHOT")
}
```

For local development with JDK 21 and Gradle 8.13, run `gradle -p sdk/kotlin test publishToMavenLocal` followed by `gradle -p sdk/sample installDist`. The [sample](sample/src/main/kotlin/Transfer.kt) reads the two AVSC files from `fixtures/` relative to the working directory. Docker supplies these from [the test catalog](../contract/fixtures/catalog.json). The sample assumes a new one-partition topic and unused test groups. Prefer the script for reproducible runs.

Create one `Messaging` instance per process and reuse it. Each stream binds to a configured logical name. The SDK connects to IPv4 loopback on port 7000 by default. The engine must share the application's network namespace. The application owns handler logic and supplies an immutable writer catalog. The sidecar owns broker access and offsets.

## Bind an Avro catalog

Give `Messaging` the platform's logical catalog name, for example `Messaging("transfers-v1")`. Use `AvroCodec.fromSchemaJson` with the exact registry strings for **every writer on this topic**. The current writer is also the reader schema. Construct the codec once and reuse it.

```kotlin
import org.apache.avro.generic.GenericData
import pillion.AvroCodec

data class Transfer(val number: Long, val amount: Long, val currency: String)

fun transferCodec(schemas: Map<String, String>): AvroCodec<Transfer> =
    AvroCodec.fromSchemaJson("transfer/2", schemas, { value, schema ->
        GenericData.Record(schema).apply {
            put("number", value.number)
            put("amount", value.amount)
            put("currency", value.currency)
        }
    }, { row ->
        Transfer(
            number = row["number"] as Long,
            amount = row["amount"] as Long,
            currency = row["currency"].toString()
        )
    })
```

The sample bundle contains `transfer/1` and `transfer/2`. Preserve exact text including whitespace. Reformatting a schema or omitting an older writer changes the [catalog ID](../docs/design/PROTOCOL.md#catalog-id-for-a-pinned-topic). The SDK computes it automatically. A mismatch stops the stream before the first event. Check the bundle and sidecar version together.

The constructor that takes parsed Avro schemas and custom implementations of `Codec` send only the logical name. They work with unpinned local peers. For the pinned sample and Confluent mode pass the codec returned by `fromSchemaJson` directly. Do not wrap it in a generic codec.

## Publish events

```kotlin
import pillion.*

suspend fun <T : Any> send(
    messaging: Messaging, codec: Codec<T>, id: String, value: T
): Receipt = messaging.publish("transfers", codec, Outgoing(id, value))
```

Call `publish` from as many places as you like, for example from every request of a web service. The sidecar works on 32 calls at a time, and the others wait for their turn. After ten seconds of waiting, a call fails with `RESOURCE_EXHAUSTED`. Each open `publishAll` takes one of the 32 places until its flow ends, even while it has nothing to send.

For sustained traffic collect `publishAll(name, codec, events)` once, where `events` is a Flow of Outgoing records. It is cold. Collecting twice publishes twice. A stream sends up to 64 events together and waits up to 1 ms to collect them. It observes negotiated limits and waits for receipts before submitting the next batch. One stream published [about 9,400 events of 1 KB per second](../docs/evidence/throughput.md), and 16 at once about 62,000. Give all events with the same key to the same stream, or they can change places. `lingerMillis` changes the wait. [A longer one](../docs/evidence/even-traffic.md) makes larger batches and delays each event more. Do not set it to 0, because every event would then wait for the receipt of the one before. A null value is a tombstone. A null key or header value is distinct from an empty byte array. Do not mutate input arrays while the SDK uses them.

| Receipt | Application action |
| --- | --- |
| PUBLISHED | Record confirmed delivery. This does not imply business processing. |
| REJECTED | Inspect the reason and retryability. Correct a bad event before retrying. |
| UNKNOWN | Reconcile against application state. Never resend the entire batch automatically. |

`UNKNOWN` really means that nobody knows. In [one test](../docs/evidence/kubernetes.md) with failures, 189 events had that receipt. 20 of them had arrived and 169 had not. Sending all of them again would have made 20 copies, and ignoring them would have lost 169. So decide which of the two does less harm, and keep the ID when you send an event again, because readers recognize a copy by it.

The `reason` in the receipt says why.

| Reason | What it means |
| --- | --- |
| `UNKNOWN_TOPIC` | Kafka does not have the topic, and Pillion never creates one. The answer takes about four seconds, because a new topic can need a moment to appear. |
| `NOT_AUTHORIZED` or `NOT_AUTHENTICATED` | Kafka does not let the sidecar write to the topic, or does not accept its credentials. |
| `UNKNOWN_WRITER` | The sidecar configuration has no schema with the codec's writer name. |
| `EVENT_TOO_LARGE`, `INVALID_EVENT`, `INVALID_HEADER` or `INVALID_TOMBSTONE` | The event cannot be published as it is. |
| `NOT_SENT` | The connection ended before this event was sent. It is safe to publish it again. |
| `DELIVERY_UNCERTAIN` or `STREAM_LOST` | Nobody confirmed the event in time. |

Keep stable IDs across retries. Capture each receipt as it arrives. A disconnected publisher reports unresolved attempts as unknown and may end collection with `PublishInterrupted`. Opening, encoding, cancellation and final drain errors can also propagate. Do not infer success or failure from absence of a receipt. The SDK does not retry publications automatically.

## Processing events

```kotlin
suspend fun <T : Any> handle(
    messaging: Messaging,
    codec: Codec<T>,
    applyOnce: suspend (String, String, T?) -> Unit
) {
    messaging.subscribe(
        "ledger",
        codec,
        requirePartitionOrder = true,
        concurrency = 8
    ) { event ->
        applyOnce(event.source, event.id, event.value)
    }
}
```

A normal return signals success. An exception is a failed attempt. See [when a handler fails](#when-a-handler-fails). For partial success use `subscribeBatch` and return one `Decision` per input in order. Concurrent handlers may run on different partitions and, with order per key, on different keys of one partition. The sidecar controls ordering. Handlers run wherever you call `subscribe`. In a plain `runBlocking` they all share one thread, so a handler that blocks it, such as a call to a database driver, holds up the others. Use several threads then:

```kotlin
withContext(Dispatchers.IO) {
    messaging.subscribe("ledger", codec, concurrency = 16) { event -> save(event) }
}
```

Anything that handlers share must then be safe for several threads. With order per key or strict order, two events that must not overlap still never run at the same time.

`concurrency` limits how many handlers run at once. `subscribe` also keeps up to 64 more events waiting in the application, so that a free handler can start the next one immediately. Running and waiting events together hold at most 16 MiB of event data. Allow for that in the application's memory if your events are large. The sidecar takes up to 500 events from Kafka at a time. A slow event does not hold up the rest of that group, except for events that must come after it. The next group waits until it is done. On shutdown the SDK returns events that have not started, and Kafka delivers them again later. An older sidecar cannot take them back, so the SDK then requests only as many events as it can handle at once. `subscribeBatch` always receives at most `concurrency` events per call. With strict order that is at most one per partition. With order per key it is at most one per key in each partition, so a batch can hold several events without a key.

Use `(source, id)` as the deduplication key. The sample uses an in-memory set only to illustrate duplicates. If the handler writes a database, insert the identity under a unique constraint and apply the effect in the same transaction. Commit before returning. For an external service, use its idempotency mechanism where available.

### Read topics from other applications

Events that Pillion did not publish work without extra settings, as long as they are Avro with the schema ID in front of the value. That is what Confluent's Avro serializer writes.

- **Identity.** `source` is `kafka`, and `id` consists of the topic's ID, the partition and the offset. It stays the same when an event is delivered again. If the other application sends an event twice, the copies have different IDs, so use a business key from the event where that matters.
- **Schemas.** Configure every schema version that the topic contains, in the application and in the sidecar. Before the other application starts to use a new version, add it on your side. An unknown one stops the subscription, and nothing is lost.
- **Order.** The order per key applies to the key bytes that the other application wrote.

The [test page](../docs/evidence/foreign-events.md) explains the choice.

### When a handler fails

A handler gets an event at most three times, with pauses of 50–99 ms and 100–199 ms in between. After the third failure the subscription stops, and `subscribe` throws `HandlerFailed`. Its cause is your own exception, its message gives the partition and offset, and `eventId` names the event. Nothing is skipped. The event comes again when the subscription is opened the next time.

| The handler | What happens |
| --- | --- |
| Throws an exception, `RetryEvent`, or runs into its own `withTimeout` | One failed attempt |
| Does not finish in time | One failed attempt, and the event comes again after a short reconnect. The limit is 10 seconds for everything the sidecar delivered together, up to 500 events. [`PageSeconds`](../engine/README.md#run-a-local-process) raises it to at most 15. After the third time `subscribe` throws `HandlerFailed` without a cause. |
| Throws `RejectEvent` | No more attempts. The event goes to quarantine if [that is configured](../docs/operations/RECOVERY.md#operating-policy). Otherwise, or if Kafka refuses the quarantine record, the subscription stops with `HandlerFailed`. |
| Throws an `Error`, such as `OutOfMemoryError` or `NotImplementedError` | The subscription stops at once with that error. An event that the codec cannot read does the same. |

**A handler must return.** The SDK cancels a handler that is out of time, but cancelling only works in code that suspends. It cannot interrupt a blocking call, and it waits for running handlers before it reconnects. A handler that blocks forever therefore stops everything without an exception. Give each blocking call its own time limit. The sidecar logs `subscription_missing` after 30 seconds and sets the signal for a blocked subscription.

`event.attempt` tells the handler which attempt this is. The sidecar logs failed attempts as `handler_failed`, with the partition, the offset, the attempt and the type of the exception. If very many fail, it writes only the first 30 in ten seconds and then `handler_failed_more`, while the [metric](../deployment/observability/README.md#interpret-the-data) counts them all. The sidecar omits the exception message. The alpha.6 worker can [print the exception and its causes](../docs/evidence/hardening-baseline.md#shutdown-and-logging). In current source, the default reporter prints the failure type or gRPC status code. Keep customer data out of exceptions and subscription names.

With `subscribeBatch`, an exception is a failed attempt for every event in the batch. To fail only some of them, return `Decision.RETRY` or `Decision.REJECT` for those.

**Waiting instead of stopping.** Some services prefer to wait until a database or another service is back. Set `OnFailure` to `wait` for the subscription in the [sidecar configuration](../docs/operations/RECOVERY.md#operating-policy). After three failed attempts the subscription then pauses for 30 seconds and tries again, for as long as it takes. The application gets no exception and sees RECONNECTING meanwhile.

This needs version 0.1.0-alpha.2 or later of both the SDK and the sidecar. Counting events that do not finish in time needs version 0.1.0-alpha.3 of the sidecar. That version can still [forget failures](../docs/evidence/unfinished-events.md#what-alpha-3-still-missed) when the time runs out, which 0.1.0-alpha.4 corrects. The SDK of alpha.2 then ends with a `StatusException` instead of `HandlerFailed`. With a sidecar older than alpha.2, only `RetryEvent` gives another attempt, and any other exception ends the subscription at once.

### When a subscription cannot run

Trying again does not help against a wrong setting. In the cases below `subscribe` throws a `StatusException`, and its message says what is wrong. The sidecar logs the same reason as `subscription_stopped`.

| Message | What to correct |
| --- | --- |
| `Kafka has no topic "orders"` | The topic name in the sidecar configuration, or create the topic. The sidecar asks for ten seconds first, so a topic that is just being created is no problem. |
| `Kafka does not allow the sidecar to read the topic`, or `to use the consumer group` | The permissions of the sidecar's account |
| `Kafka does not accept the credentials of the sidecar` | The mounted key and secret. Restart the pod, because the sidecar reads them at startup. |
| `the sidecar has no subscription named "ledger"` | The name in the application or in the sidecar configuration |
| `catalog mismatch` | The schemas. The application and the sidecar need the same files and the same writer names. |
| `the event at partition 0 offset 12 has schema ID 57, which is not configured` | Add that schema to the application and the sidecar. An event with only one of the headers `sidecar.source` and `sidecar.event-id` is reported in the same way. |
| `the event at partition 0 offset 12 is larger than the limit of 1 MiB` | The publisher of that event. The sidecar cannot read it or skip it. |
| `the quarantine topic cannot be used: …` | The name in `QuarantineTopic`, or create the topic |
| `the group has no saved position` | Nothing, if the group is new or somebody [added partitions](../docs/operations/OPERATIONS.md#adding-partitions). [`MissingOffset`](../docs/operations/RECOVERY.md#operating-policy) decides whether it may start with the oldest event. |

If Kafka cannot be reached, the SDK keeps reconnecting instead.

### Choose an order

`Ordering` in the sidecar configuration sets the order for each subscription. It is the biggest choice for speed.

| | Any order (`none`) | Order per key (`key`) | Strict order (`partition`) |
| --- | --- | --- | --- |
| What a handler can rely on | Nothing about order. Two events with the same key can run at the same time. | Events with the same key run one at a time, as written. Different keys run at the same time. | Events of one partition run one at a time, as written, whatever their keys. |
| Catching up with 5 ms of work per event | About 11,000 events per second | About 10,500 events per second | About 1,400 events per second |
| What sets the pace | `concurrency` | `concurrency` and the busiest key | The number of partitions and the busiest one. A higher `concurrency` than partitions does not help. |
| An event that keeps failing | [Stops the subscription](#when-a-handler-fails). Other events go on while the event is tried again, so some of them are delivered again after a restart. | Stops the subscription. Other keys go on while the event is tried again, so some of their events are delivered again after a restart. | Stops the subscription after the other partitions finish their part of the batch |
| An event the handler rejects | Goes to quarantine if that is configured. Otherwise the same as an event that keeps failing. | Same as an event that keeps failing | Same as an event that keeps failing |
| Fits | Events that stand alone, or handlers that ignore outdated updates | Updates to many separate things, such as accounts or orders | Changes that depend on each other across keys, if those keys share a partition. They usually do not, unless the topic has only one. |

The [measurements](../docs/evidence/order-per-key.md) used 12 partitions, 256 keys, up to 64 events at once and one local broker. Your rates will differ, but the reason for the gaps stays: strict order runs at most one event per partition at a time, and order per key at most one per key. The gain needs more handlers than partitions, and evenly spread keys. With 5 ms of work, the default of 8 handlers limits every setting to 1,600 events per second. If one key has a fifth of the events, the limit is 1,000.

**Using order per key**

- It needs version 0.1.0-alpha.2 or later of both the SDK and the sidecar. [Update both](../docs/operations/OPERATIONS.md#replay-upgrades-and-rollback) before changing the setting.
- Publish with a key, as in `Outgoing(id, value, key)`. Events without a key share one order within their partition. An empty key is not a missing key.
- A key keeps its order only while it stays in one partition. [Adding partitions](../docs/operations/OPERATIONS.md#adding-partitions) to a topic can move it.
- One busy key still runs one event at a time.
- Events of other keys that finished behind an unfinished one are delivered again after a failure, and also after a normal shutdown or rollout. Handlers must recognize repeats.
- A blocked event stops the whole subscription until it is repaired. See the [blocked event steps](../docs/operations/OPERATIONS.md#diagnostics-and-response).

Set `requireOrder` on `subscribe` or `subscribeBatch` when a handler relies on order. `EventOrder.KEY` accepts order per key and strict order. `EventOrder.PARTITION` accepts only strict order, and `requirePartitionOrder = true` means the same. The SDK checks the sidecar's response on each open, including reconnects, and fails before any delivery if the order is weaker. Without this option it accepts every setting. `requireOrder` needs version 0.1.0-alpha.2 or later. No setting keeps order across partitions.

## Run a worker

*Needs version 0.1.0-alpha.6 or later of the SDK.*

If your application only handles events, write the handler and call `runWorker`. It runs the whole process.

```kotlin
import pillion.*

fun main() {
    val codec = transferCodec(loadSchemas())
    runWorker("transfers-v1") {
        subscribe("ledger", codec, EventOrder.KEY) { event ->
            save(event.source, event.id, event.value)
        }
    }
}
```

| What happens | What `runWorker` does |
| --- | --- |
| The pod is stopped (SIGTERM) | Running handlers get `drainMillis` to finish, 30 seconds unless you change it. Keep this at least 20 seconds below the grace period of the pod, because the sidecar needs up to 15 seconds after the application. |
| The sidecar restarts | It opens the subscription again. Your process goes on. |
| A subscription ends with an error, such as `HandlerFailed` or different schemas | The others finish their running handlers. Then the process ends with exit code 1, and Kubernetes starts it again. |
| A handler never returns | The process ends anyway when `drainMillis` is over. The event is delivered again. |

- Name as many subscriptions as you need. During drain, the current source returns unstarted events for both single and batch handlers when the sidecar supports it. Older peers need the handler to process admitted events. In alpha.6 [a batch already in flight can still start](../docs/evidence/hardening-baseline.md#shutdown-and-logging).
- A handler that also publishes uses `messaging.publish` inside the block.
- The default reporter writes to standard error. A custom `onFailure` receives the [original exception chain](../docs/evidence/hardening-local.md). Filter sensitive details before logging.
- Do not close what your handlers need, such as a database pool, in a shutdown hook of your own. Java runs all hooks at the same time, so it would close under running handlers.

With the [readiness check of the sidecar](../docs/operations/OPERATIONS.md#what-readiness-proves), a new version that cannot open its subscriptions does not replace the old one. The application needs no check of its own. [What we tested](../docs/evidence/worker-readiness.md)

## Subscribe in an application that does more

Use `subscribe` directly if the process also does other work, such as answering web requests. Then it is up to you to notice when a subscription ends, and to stop it in an orderly way.

- Keep one job per logical name. `subscribe` returns only when it was stopped, and throws if it cannot go on.
- Pass a `CompletableDeferred<Unit>` as `drain`, and complete it when your application stops. Wait for the job with a time limit before you close `Messaging`.
- The SDK opens the stream again after a sidecar drain or a subscription RPC ending with UNAVAILABLE or DEADLINE_EXCEEDED. Each attempt uses a fresh stream. The retry delay starts at 50–100 ms and doubles up to a jittered ceiling of five seconds. Without a sidecar, the SDK looks for it every second, and calls to `publish` fail meanwhile. So after the sidecar is back, publishing works [within about a second](../docs/evidence/reconnecting.md) and the subscription opens within about six. Kafka reassignment can take longer. Do not wrap the call in another automatic retry loop.

Read `subscriptionStates.value` to show the state, or collect the flow for changes. Check each required name explicitly. A name is absent until first used. OPEN means that the sidecar accepted this stream. Track Kafka progress separately. CONNECTING and RECONNECTING indicate startup and recovery. DRAINING covers either peer's drain. STOPPED covers deliberate completion or cancellation. FAILED retains a terminal failure until the application explicitly starts a new subscription. Capture the exception at the worker boundary for diagnosis.

Completing the shutdown signal during backoff stops retries. An interrupted drain can still throw. Cancellation aborts unfinished work and can cause redelivery after a business effect. A competing live owner, bad catalog, decoder error or `HandlerFailed` requires investigation. If a handler's own gRPC call fails with UNAVAILABLE, that is a failed attempt and never a lost sidecar.

The [protocol](../docs/design/PROTOCOL.md) and [engine guide](../engine/README.md) describe deadlines, replay, catalog restrictions and local security assumptions.
