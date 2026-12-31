# Kotlin SDK quick start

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
    implementation("io.github.trydalv:pillion-kotlin:0.1.0-alpha.1")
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

For sustained traffic collect `publishAll(name, codec, events)` once, where `events` is a Flow of Outgoing records. It is cold. Collecting twice publishes twice. A stream batches at most 64 events by default with a 5 ms linger, observes negotiated limits and waits for receipts before submitting the next batch. A null value is a tombstone. A null key or header value is distinct from an empty byte array. Do not mutate input arrays while the SDK uses them.

| Receipt | Application action |
| --- | --- |
| PUBLISHED | Record confirmed delivery. This does not imply business processing. |
| REJECTED | Inspect the reason and retryability. Correct a bad event before retrying. |
| UNKNOWN | Reconcile against application state. Never resend the entire batch automatically. |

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

A normal return signals success. Throw `RetryEvent()` for a transient handler failure or `RejectEvent()` for permanent rejection. By default the engine stops on rejection. Only an approved unordered binding can quarantine an explicit rejection after durable confirmation. See the [recovery policy](../docs/operations/RECOVERY.md). Other exceptions terminate processing. For partial success use `subscribeBatch` and return one `Decision` per input in order. Concurrent handlers may run on different partitions. The sidecar controls ordering. Move blocking work onto an appropriate dispatcher.

`concurrency` limits how many handlers run at once. `subscribe` also keeps up to 64 more events waiting in the application, so that a free handler can start the next one immediately. Running and waiting events together hold at most 16 MiB of event data. Allow for that in the application's memory if your events are large. The sidecar takes up to 500 events from Kafka at a time. A slow event does not hold up the rest of that group, except for events that must come after it. The next group waits until it is done. On shutdown the SDK returns events that have not started, and Kafka delivers them again later. An older sidecar cannot take them back, so the SDK then requests only as many events as it can handle at once. `subscribeBatch` always receives at most `concurrency` events per call.

Use `(source, id)` as the deduplication key. The sample uses an in-memory set only to illustrate duplicates. If the handler writes a database, insert the identity under a unique constraint and apply the effect in the same transaction. Commit before returning. For an external service, use its idempotency mechanism where available.

### Choose an order

`Ordering` in the sidecar configuration sets the order for each subscription. It is the biggest choice for speed.

| | Any order (`none`) | Strict order (`partition`) |
| --- | --- | --- |
| What a handler can rely on | Nothing about order. Two events with the same key can run at the same time. | Events of one partition run one at a time, as written. That covers all events with the same key while the key stays in one partition. |
| Catching up with 5 ms of work per event | About 10,900 events per second | About 1,400 events per second |
| What sets the pace | `concurrency` | The number of partitions and the busiest one. A higher `concurrency` than partitions does not help. |
| An event that keeps failing | Stops the subscription | Stops the subscription after the other partitions finish their part of the batch |
| An event the handler rejects | Stops the subscription, or goes to quarantine if that is configured | Same as an event that keeps failing |
| Fits | Events that stand alone, or handlers that ignore outdated updates | Changes to the same thing that must be applied step by step |

The [measurements](../docs/evidence/larger-deliveries.md) used 12 partitions, up to 64 events at once and one local broker. Your rates will differ, but the reason for the gap stays: strict order runs at most one event per partition at a time.

Set `requirePartitionOrder = true` on `subscribe` or `subscribeBatch` when a handler relies on per-partition order. The SDK checks the sidecar's response on each open, including reconnects. An unordered binding fails before any delivery. Omitting the option accepts either mode. Neither mode guarantees order across partitions.

## Supervise a worker

Keep one subscription job per logical name. The SDK reopens after a sidecar drain or a subscription RPC ending with UNAVAILABLE or DEADLINE_EXCEEDED. Each attempt uses a fresh stream. The retry delay starts at 50–100 ms and doubles up to a jittered ceiling of five seconds. This bounds the delay between attempts. Kafka reassignment and channel recovery can take longer. Do not wrap this call in another automatic retry loop.

The following example lets a required worker fail its enclosing scope on a terminal error. Use a separate supervisor when other capabilities must stay available. Have the process shutdown hook complete a shared `CompletableDeferred<Unit>`. Pass a drain budget shorter than the pod's remaining grace period and wait for the worker before closing the shared client.

```kotlin
import kotlinx.coroutines.*
import kotlinx.coroutines.selects.select
import pillion.*

fun ledgerStreamReady(sdk: Messaging): Boolean =
    sdk.subscriptionStates.value["ledger"] == SubscriptionState.OPEN

suspend fun <T : Any> runLedger(
    sdk: Messaging, codec: Codec<T>, shutdown: Deferred<Unit>,
    drainMillis: Long, handle: suspend (Incoming<T>) -> Unit
) = coroutineScope {
    val worker = async {
        sdk.subscribe(
            "ledger",
            codec,
            requirePartitionOrder = true,
            drain = shutdown,
            handler = handle
        )
    }
    select<Unit> {
        worker.onAwait { }
        shutdown.onJoin { withTimeout(drainMillis) { worker.await() } }
    }
}
```

Read `subscriptionStates.value` from your application readiness check or collect the state flow for changes. Check each required name explicitly. A name is absent until first used. OPEN means that the sidecar accepted this stream. Track Kafka progress separately. CONNECTING and RECONNECTING indicate startup and recovery. DRAINING covers either peer's drain. STOPPED covers deliberate completion or cancellation. FAILED retains a terminal failure until the application explicitly starts a new subscription. Capture the exception at the worker boundary for diagnosis.

Completing the shutdown signal during backoff stops retries. An interrupted drain can still throw. Cancellation aborts unfinished work and can cause redelivery after a business effect. A competing live owner, bad catalog, decoder error or unexpected handler exception requires investigation. An exception from a handler's own gRPC client propagates even if its code is UNAVAILABLE.

The [protocol](../docs/design/PROTOCOL.md) and [engine guide](../engine/README.md) describe deadlines, replay, catalog restrictions and local security assumptions.
