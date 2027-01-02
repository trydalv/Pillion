# v1 streaming and Avro contracts

[Home](../../README.md) · [Delivery invariants](ARCHITECTURE.md) · [Verification](../project/VERIFICATION.md)

The [v1 schema](../../proto/sidecar/v1/events.proto) and [executable example](../../contract/README.md) define the M2 candidate. The M1 benchmark protocol remains separate. See [open gates](../evidence/M2-local.md) before adopting this API.

## Implementation boundaries before v1

The tables below describe the candidate wire contract. Current behavior is narrower in several places.

- [Kotlin publication](../../sdk/kotlin/src/main/kotlin/pillion/Messaging.kt) uses one batch awaiting receipts per stream. The [server](../../engine/publish.go) works on 32 publisher streams at a time and waits for all callbacks in each batch. More streams wait up to ten seconds before they are answered, and then end with RESOURCE_EXHAUSTED. The advertised ceilings do not promise that much parallel work.
- [Subscription dispatch](../../engine/subscribe.go) uses a single page of at most 500 records and frames of at most 64. Ordered subscriptions [read ahead](../evidence/ordered-catch-up.md) so that a page mixes partitions. The Kotlin `subscribe` keeps [up to 64 events waiting](../evidence/larger-deliveries.md) for its handlers if the sidecar can take back the ones it never starts. A zero window at open avoids joining. A later pause does not suspend the page deadline. The engine uses terminal RPC errors and does not currently emit StreamStatus frames.
- The SDK opens with zero credit on every attempt. It grants credit only after the sidecar has named its order and its limits, and never more than those limits allow. It always checks for a recognized ordering enum. When the application sets `requireOrder` or `requirePartitionOrder = true`, the sidecar must also confirm that order. `EventOrder.KEY` accepts partition ordering as well, which is stricter. A server-requested clean drain ends one session. The Kotlin subscription reconnects unless the application is stopping. See [lifecycle qualification](../project/VERIFICATION.md#subscription-lifecycle).
- An event has exactly one nonempty `sidecar.source` and `sidecar.event-id` header each, or neither. Without them, the sidecar sets the source to `kafka` and the ID to [topic ID, partition and offset](../evidence/foreign-events.md). One without the other stops the subscription. Cloud startup resolves pinned writer versions and disallows schema references. The sidecar checks framing and mappings but does not decode each Avro datum.

## Stream lifecycle and compatibility

Use separate bidirectional streams for `sidecar.v1.EventService/Publish` and `Subscribe`. Send one open first. Wait for opened before sending data. The logical name selects a configured binding, never a client-supplied topic. Catalog IDs must match. The client advertises its highest minor version, and the server selects the lower maximum (currently 0). All v1 implementations support minor 0. Send only negotiated features. A breaking change requires a parallel major package and RPC path. Reserve deleted names and numbers. Ignore additive message fields, fail closed on an unknown frame or [ordering value](#subscribe) and treat unknown publication outcomes as uncertain.

| Bound | v1 candidate |
| --- | --- |
| Uncompressed serialized Protobuf frame | 4 MiB including envelope |
| Serialized Event, including headers | 1 MiB |
| Batch including results | 1 to 1,024 records |
| Outstanding per stream | 8,192 records and 16 MiB of encoded events, or lower advertised limits |
| Event ID, token, result reason | 1 to 128 UTF-8 bytes, 1 to 64 opaque bytes, 0 to 64 UTF-8 bytes respectively |

An invalid first frame, repeated open, empty batch, invalid result or excessive capacity ends the stream with INVALID_ARGUMENT. Denied names return PERMISSION_DENIED, catalog mismatches FAILED_PRECONDITION and a competing subscriber ALREADY_EXISTS. An oversized frame or a delivery that cannot fit a positive window returns RESOURCE_EXHAUSTED. Reject invalid individual publish events independently. Use only non-sensitive reason codes.

A subscription that Kafka refuses ends as well. The status is FAILED_PRECONDITION if Kafka has called the topic unknown for ten seconds, PERMISSION_DENIED without access to the topic or the group, and UNAUTHENTICATED if it does not accept the sidecar's credentials. An event that the sidecar cannot read ends it with FAILED_PRECONDITION and the event's position. A client must not reopen by itself after any of these. The description is for people and can change.

The engine publishes record batches of up to 1 MiB, which fits the default broker and topic limit. Keep a topic's `max.message.bytes` at or above that default. Kafka adds its own framing, so an event within about 200 bytes of 1 MiB can be refused after it passes the size check. A refused event is reported as rejected with `EVENT_TOO_LARGE`. It is certainly not in Kafka.

`UNKNOWN_TOPIC`, `NOT_AUTHORIZED` and `NOT_AUTHENTICATED` name the other refusals. The outcome is REJECTED as long as the sidecar never sent the event to a broker. It is UNKNOWN if it did, for example because the topic was deleted meanwhile. The sidecar never creates a topic and does not let the broker create one for it.

The Go engine keeps the local binding reserved until consumer cleanup finishes. During drain or after the previous RPC context has been cancelled, a new open receives UNAVAILABLE until release. A live competitor receives ALREADY_EXISTS. A client must surface that conflict. Older engines can also return ALREADY_EXISTS during teardown. Upgrade the engine alongside the SDK and investigate the owner before restarting a failed subscription.

Publish drain follows the last batch. Return all receipts before drained. On subscribe, either peer can request drain. Stop dispatch once drain is observed and continue to accept outstanding results. Drained ends the stream after all attempts settle. It guarantees neither a commit nor a successful business effect. Set a bounded deadline. On timeout, cancellation or premature half-close, discard session state, treat missing receipts as unknown and leave unfinished deliveries eligible for replay. The probe reports premature half-close as FAILED_PRECONDITION. Reconnect with a fresh open, never reuse old tokens.

The Kotlin subscriber reopens after a peer drain followed by Drained and normal end of stream, or after an RPC fails with UNAVAILABLE or DEADLINE_EXCEEDED. Application drain takes precedence if both peers drain. An unannounced Drained, a normal end without Drained or any other status, such as the ABORTED that follows a [failed event](#subscribe), terminates the call. The SDK does not reinterpret an application's own gRPC exception as a sidecar failure. Publishers retain their separate uncertainty rules.

Reuse channels. Keep publish and subscription streams independent. Use one read loop and one serialized write loop per stream so neither direction waits for the other to drain. Do not issue a synchronous RPC per event. Consider `PublishOnce` later for diagnostics if justified. No public `Commit`, `Seek`, raw topic selection or administration calls.

### Catalog ID for a pinned topic

The platform gives the application a logical catalog name and a complete map of writer references to exact registry schema strings for the topic. Both peers construct the existing `Open.catalog` value independently. The sidecar uses the verified registry pins in Confluent mode, or the local `WriterSHA256` map in the pinned test fixture. The SDK hashes the strings it parses, before any Avro rewriting.

1. For each writer, hex-encode its UTF-8 reference. Append `=`, the hex SHA-256 of the exact UTF-8 schema text, and one LF byte. Use lowercase hex throughout.
2. Sort the full lines in ascending ASCII byte order. Concatenate them, including the final LF. Compute the lowercase hex SHA-256 of that byte sequence.
3. Join the logical name, the reserved suffix marker `@sha256:` and the result. The fixture ID is `transfers-v1@sha256:de44d025bf3f10a1205ae910621a1af0b50f654441b845511bf598cd6ddf3a33`.

The server compares the ID before admitting a publish or subscribe stream. A missing, extra or changed writer for this topic fails with FAILED_PRECONDITION. Registry IDs and unrelated topics are excluded. The check detects configuration drift between cooperating peers. It cannot authenticate clients or prove that a custom encoder supplied a valid Avro datum.

The protobuf shape is unchanged. The pinned ID is a deployment compatibility change. An older name-only client cannot open a pinned binding. A new pinned client cannot open a name-only peer. Roll the sidecar and application together. The standalone M2 probe and unpinned local configurations retain name-only IDs.

## Publish

- Open binds the destination. Each record has a nonzero, strictly increasing attempt number within the stream, a stable event ID scoped by producer, optional key bytes, optional payload bytes, ordered repeated headers with nullable values and an approved writer-schema reference. Preserve null versus empty and duplicate header names.
- Correlation identifies one submission attempt. Event identity survives retries, redelivery and replay. Agree on propagation in approved Kafka headers without breaking existing consumers. For older records lacking event IDs, a source-cluster/topic/partition/offset identity can identify redelivery of that record, but cannot detect two separate publications of the same business event.
- The SDK batches by record count, encoded bytes and maximum wait, whichever comes first. A single oversized record fails explicitly. Bound pending results and queued bytes on both sides. Reject or suspend new submissions when full.
- Correlate per-record results even across batches. `PUBLISHED` requires a successful Kafka delivery report. `REJECTED` means definitively not published, with a stable reason and retryability. `UNKNOWN` means a write may have succeeded. A disconnected stream with unresolved submissions implies uncertainty. Never blindly retry a whole partially successful batch.
- Enable Kafka producer idempotence, `acks=all`, bounded delivery deadlines and compatible in-flight limits. Kafka's internal retries do not deduplicate new application submissions. For strict publication order, serialize submission per required ordering domain and resolve uncertain predecessors before advancing. Avoid automatic stream replay without an explicit application policy.

## Subscribe

Business subscriptions read committed Kafka data. An aborted record never receives a delivery token. An open transaction can hold back subsequent records on its partition even when the handler has credit. Processing order is a separate setting. All ordering modes use the same isolation level. See the [input checks](../evidence/transactions.md).

| Direction | Frame | Required semantics |
| --- | --- | --- |
| SDK → sidecar | Open | First frame names an approved subscription, supported contract version and initial record/byte limits. |
| Sidecar → SDK | Opened | New session identifier, effective ordering, negotiated limits, attempts per event and whether unstarted events can be returned. Reject incompatible options. |
| SDK → sidecar | Capacity | Replace the absolute in-flight record and byte limits. Zero pauses new dispatch. |
| Sidecar → SDK | Delivery batch | Events with stable identities, writer-schema references, opaque per-attempt delivery tokens and the number of the attempt. |
| SDK → sidecar | Result batch | Token plus success, retryable failure or explicit permanent rejection, with a bounded reason code. During a drain, also events that no handler has seen. |
| Sidecar → SDK | Status or error | Distinguish temporarily paused, throttled, invalid contract, unauthorized and terminal failure. |
| Either direction | Drain or close | Stop new deliveries, finish bounded outstanding work and close. Unresolved records remain replayable. |

Use one active stream per local subscription initially. A second open must not silently take ownership. Bind each opaque token to the live session, partition ownership epoch and attempt. Accept a result once. Ignore duplicate, stale, expired or superseded tokens without releasing capacity twice. Never accept offsets from clients. A processing acknowledgement is distinct from a durable Kafka offset commit.

The sender debits outstanding counts and encoded event bytes on dispatch. Only a valid terminal attempt result or invalidation frees that attempt's credit. A retry consumes new credit. Reducing the window does not cancel existing handlers. Bound unresolved offsets independently. Negotiate a maximum single record and batch that fit the transport and application windows. Fail impossible configurations instead of stalling forever. Allow control frames through while data is paused. Back off and reconnect with jitter after failure, reopen and obtain fresh tokens.

**Ordering values.** `Subscribed.ordering` names the order that the sidecar keeps. `ORDERING_PARTITION` allows one unfinished event per partition. `ORDERING_KEY` allows one per key and partition. Events without a key share one order within their partition, and an empty key is not a missing key. `ORDERING_NONE` promises no order. A client must end the stream on any value that it does not know, including `ORDERING_UNSPECIFIED`, before it handles an event. A client that needs order per key can accept `ORDERING_PARTITION`, which is stricter. `ORDERING_KEY` is not negotiated. It appears when the platform sets the subscription to `key`, and the published SDK 0.1.0-alpha.1 refuses it. Follow the [upgrade order](../operations/OPERATIONS.md#replay-upgrades-and-rollback).

**Concurrent failures.** A received terminal handler decision on a live subscription takes precedence over an unrelated uncertain commit or quarantine write. Stop preserves the failed token. Wait enforces the pause. The uncertain write remains unconfirmed. Cancellation can prevent delivery of the final status, and a requested drain keeps its shutdown behavior. A new failure beyond 1,000 remembered positions stops the stream with RESOURCE_EXHAUSTED to preserve the existing counts. Topic replacement resets these counts and the rejection breaker.

**Failed events.** `Subscribed.max_attempts` says how often a handler can get an event, and `Delivery.attempt` counts from 1. An event that fails that often, or is rejected without quarantine, stays uncommitted. The sidecar lets the rest of the page finish and then ends the stream with ABORTED. The description names the partition and offset, and the trailer `sidecar-token-bin` holds the token of the failed attempt, so that the client can find its own exception. An event that is not finished before the deadline of its page counts as a failed attempt too. The stream then ends with DEADLINE_EXCEEDED, and the next stream continues with the attempt after it. The third time ends with ABORTED. A client must not reopen by itself after ABORTED. If the platform sets the subscription to wait, the stream ends with UNAVAILABLE instead, and so does every open during the pause. A drain that was requested before the end of the stream still completes normally. A sidecar that does not set `max_attempts` ends the stream with FAILED_PRECONDITION and names no event.

The reason in a result is the type of the exception. The sidecar logs it only if it consists of ASCII letters, digits, `.`, `_` and `$`. Anything else could be free text with customer data and is logged as `OTHER`.

**Returning unstarted events.** A sidecar that sets `Subscribed.returns_unstarted` accepts `PROCESSING_NOT_STARTED` once either peer has requested drain. It releases the attempt without counting a try or a failure. The event stays uncommitted, so the next subscription receives it again. Outside a drain, returning an outstanding event ends the stream with INVALID_ARGUMENT. Never send it to a sidecar that did not set the field. A Capacity frame that crosses with the sidecar's own drain has no effect.

**Errors while events are outstanding.** The sidecar leaves the consumer group before the client receives the error status, so another pod can already own the partitions. It therefore sends Drain first, and the SDK starts none of the events that are still waiting. The status then follows without Drained. Handlers that already run can still finish, so effects must be idempotent.

Use transport status for stream-wide errors and structured results for record-level failures. Do not expose secrets, payloads or internal stack traces. Use a versioned package such as `sidecar.v1`. Reserve deleted fields, add fields compatibly and define safe unknown-enum behaviour. Unrecognized outcomes must never count as success.

## Avro across the boundary

Protobuf describes the gRPC envelope. Avro describes event data. Target interoperability with existing JVM producers and consumers without per-event JSON conversion or per-event registry requests.

**Candidate division of work**

1. The Kotlin SDK uses generated Avro types or a codec supplied by the application to encode one binary datum. It identifies its actual writer schema using an agreed contract reference. No Kafka or registry credentials in the SDK.
2. The Go sidecar resolves the reference against the destination's allowed subjects and versions. Cache immutable mappings and schema references with bounded memory and coalesced concurrent misses. Reject unknown mappings. Never substitute the latest schema for the actual writer.
3. Apply the existing Confluent framing exactly once. For the common Avro payload-prefix format this is a version byte, a four-byte big-endian schema ID and the Avro datum. Confirm the actual environment's framing, subject naming and key format before freezing v1. Do not assume keys use Avro. Preserve null tombstones without framing.
4. On consume, identify the writer from the original framing and provide the SDK the datum plus a catalog-scoped writer reference. Use a verified, immutable catalog packaged with both peers, including schema dependencies. Distribute new catalogs before changing the binding. Reject missing writers. The SDK resolves writer to reader using Avro rules. A registry ID alone is insufficient for a credential-free SDK without a mapping.
5. Permit warm-cache operation with known immutable mappings during registry outages. Pause or fail clearly on an unresolved cache miss. Treat malformed data separately from registry unavailability. No automatic registration or compatibility changes from the sidecar.

Check whether existing topics use schema references, logical types, special subject strategies or registry rules. Verifying a schema reference alone does not validate datum bytes. Measure actual decoding and validation against trusted forwarding and document the chosen trust policy. Pin fixtures produced by the existing JVM serializer and verify both directions, including schema evolution. No CloudEvents wrapper required.

## Kotlin SDK

The [Kotlin SDK](../../sdk/README.md) is packaged as a Maven artifact. Applications supply a codec and use logical bindings. The [plain Kotlin application](../../sdk/sample/src/main/kotlin/Transfer.kt) provides a runnable example.

```kotlin
messaging.publish("payment-completed", paymentCodec, Outgoing(eventId, payment, keyBytes))
messaging.publishAll("payment-completed", paymentCodec, paymentFlow).collect { saveReceipt(it) }

messaging.subscribe("order-created", orderCodec) { event ->
    orderService.process(event)
}
```

A single publish suspends until its outcome is known or reported uncertain. Streaming publication must expose per-event failures and bound submissions. A successful handler return acknowledges work. A classified exception signals retry or rejection. Cancellation and unfinished work never imply success. A batch handler must return per-record outcomes or implement explicit all-or-retry semantics. Do not acknowledge unprocessed records after partial completion. Expose event identity and trace context to handlers for deduplication and diagnostics. The current handler receives raw headers. Batch spans link valid traceparent values already present on the event.

The SDK owns channels, independent stream pumps, reconnection, bounded coroutine concurrency, batching and drain. It must work in a plain Kotlin process. Spring Boot support is an optional later adapter. A second language should pass the same protocol tests using generated stubs.

## References

[gRPC performance](https://grpc.io/docs/guides/performance/) · [Flow control](https://grpc.io/docs/guides/flow-control/) · [Kotlin streaming](https://grpc.io/docs/languages/kotlin/basics/) · [Confluent framing and subjects](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html) · [Avro schema resolution](https://avro.apache.org/docs/1.12.0/specification/)
