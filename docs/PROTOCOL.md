# Proposed v1 streaming and Avro contracts

[Home](../README.md) · [Delivery invariants](ARCHITECTURE.md) · [Verification](VERIFICATION.md)

This is a design sketch. No generated API exists yet. M1 can use a disposable benchmark protocol. M2 must settle field numbers, limits, versioning and compatibility tests before the SDK depends on it.

## RPCs

```protobuf
service EventService {
  rpc Publish(stream PublishRequest) returns (stream PublishResult);
  rpc Subscribe(stream SubscriptionRequest) returns (stream SubscriptionResponse);
}
```

Reuse channels. Keep publish and subscription streams independent. Use one read loop and one serialized write loop per stream so neither direction waits for the other to drain. Do not issue a synchronous RPC per event. Consider `PublishOnce` later for diagnostics if justified. No public `Commit`, `Seek`, raw topic selection or administration calls.

## Publish

- A request names an allowed destination and contains one or more records. Each has a request correlation ID, stable event ID scoped by producer, optional key bytes, optional payload bytes, ordered repeated headers with nullable values and an approved writer-schema reference. Preserve null versus empty and duplicate header names.
- Correlation identifies one submission attempt. Event identity survives retries, redelivery and replay. Agree on propagation in approved Kafka headers without breaking existing consumers. For older records lacking event IDs, a source-cluster/topic/partition/offset identity can identify redelivery of that record, but cannot detect two separate publications of the same business event.
- The SDK batches by record count, encoded bytes and maximum wait, whichever comes first. A single oversized record fails explicitly. Bound pending results and queued bytes on both sides. Reject or suspend new submissions when full.
- Correlate per-record results even across batches. `PUBLISHED` requires a successful Kafka delivery report. `REJECTED` means definitively not published, with a stable reason and retryability. `UNKNOWN` means a write may have succeeded. A disconnected stream with unresolved submissions implies uncertainty. Never blindly retry a whole partially successful batch.
- Enable Kafka producer idempotence, `acks=all`, bounded delivery deadlines and compatible in-flight limits. Kafka's internal retries do not deduplicate new application submissions. For strict publication order, serialize submission per required ordering domain and resolve uncertain predecessors before advancing. Avoid automatic stream replay without an explicit application policy.

## Subscribe

| Direction | Frame | Required semantics |
| --- | --- | --- |
| SDK → sidecar | Open | First frame names an approved subscription, supported contract version and initial record/byte limits. |
| Sidecar → SDK | Opened | New session identifier, effective ordering and negotiated limits. Reject incompatible options. |
| SDK → sidecar | Capacity | Replace the absolute in-flight record and byte limits. Zero pauses new dispatch. |
| Sidecar → SDK | Delivery batch | Events with stable identities, writer-schema references and opaque per-attempt delivery tokens. |
| SDK → sidecar | Result batch | Token plus success, retryable failure or explicit permanent rejection, with a bounded reason code. |
| Sidecar → SDK | Status or error | Distinguish temporarily paused, throttled, invalid contract, unauthorized and terminal failure. |
| Either direction | Drain or close | Stop new deliveries, finish bounded outstanding work and close. Unresolved records remain replayable. |

Use one active stream per local subscription initially. A second open must not silently take ownership. Bind each opaque token to the live session, partition ownership epoch and attempt. Accept a result once. Ignore duplicate, stale, expired or superseded tokens without releasing capacity twice. Never accept offsets from clients. A processing acknowledgement is distinct from a durable Kafka offset commit.

The sender debits outstanding counts and encoded event bytes on dispatch. Only a valid terminal attempt result or invalidation frees that attempt's credit. A retry consumes new credit. Reducing the window does not cancel existing handlers. Bound unresolved offsets independently. Negotiate a maximum single record and batch that fit the transport and application windows. Fail impossible configurations instead of stalling forever. Allow control frames through while data is paused. Back off and reconnect with jitter after failure, reopen and obtain fresh tokens.

Use transport status for stream-wide errors and structured results for record-level failures. Do not expose secrets, payloads or internal stack traces. Use a versioned package such as `sidecar.v1`. Reserve deleted fields, add fields compatibly and define safe unknown-enum behaviour. Unrecognized outcomes must never count as success.

## Avro across the boundary

Protobuf describes the gRPC envelope. Avro describes event data. Target interoperability with existing JVM producers and consumers without per-event JSON conversion or per-event registry requests.

**Proposed division of work**

1. The Kotlin SDK uses generated Avro types or a codec supplied by the application to encode one binary datum. It identifies its actual writer schema using an agreed contract reference. No Kafka or registry credentials in the SDK.
2. The Go sidecar resolves the reference against the destination's allowed subjects and versions. Cache immutable mappings and schema references with bounded memory and coalesced concurrent misses. Reject unknown mappings. Never substitute the latest schema for the actual writer.
3. Apply the existing Confluent framing exactly once. For the common Avro payload-prefix format this is a version byte, a four-byte big-endian schema ID and the Avro datum. Confirm the actual environment's framing, subject naming and key format before freezing v1. Do not assume keys use Avro. Preserve null tombstones without framing.
4. On consume, identify the writer from the original framing and provide the SDK the datum plus a session-scoped writer reference. Provide verified writer schemas and dependencies once per session when needed, before first use, or resolve from a verified packaged catalog. M2 selects the mechanism. The SDK resolves writer to reader using Avro rules. A registry ID alone is insufficient for a credential-free SDK without a mapping.
5. Permit warm-cache operation with known immutable mappings during registry outages. Pause or fail clearly on an unresolved cache miss. Treat malformed data separately from registry unavailability. No automatic registration or compatibility changes from the sidecar.

Check whether existing topics use schema references, logical types, special subject strategies or registry rules. Verifying a schema reference alone does not validate datum bytes. Measure actual decoding and validation against trusted forwarding and document the chosen trust policy. Pin fixtures produced by the existing JVM serializer and verify both directions, including schema evolution. No CloudEvents wrapper required.

## Kotlin SDK

Publish a thin coroutine-based library as an internal Maven artifact. Keep generated stubs available for other languages. The following calls illustrate intent.

```kotlin
messaging.publish("payment-completed", eventId, orderId, payment)
messaging.publishAll("payment-completed", paymentFlow)

messaging.subscribe<OrderCreated>("order-created") { event ->
    orderService.process(event)
}
```

A single publish suspends until its outcome is known or reported uncertain. Streaming publication must expose per-event failures and bound submissions. A successful handler return acknowledges work. A classified exception signals retry or rejection. Cancellation and unfinished work never imply success. A batch handler must return per-record outcomes or implement explicit all-or-retry semantics. Do not acknowledge unprocessed records after partial completion. Expose event identity and trace context to handlers for deduplication and diagnostics.

The SDK owns channels, independent stream pumps, reconnection, bounded coroutine concurrency, batching and drain. It must work in a plain Kotlin process. Spring Boot support is an optional later adapter. A second language should pass the same protocol tests using generated stubs.

## References

[gRPC performance](https://grpc.io/docs/guides/performance/) · [Flow control](https://grpc.io/docs/guides/flow-control/) · [Kotlin streaming](https://grpc.io/docs/languages/kotlin/basics/) · [Confluent framing and subjects](https://docs.confluent.io/platform/current/schema-registry/fundamentals/serdes-develop/index.html) · [Avro schema resolution](https://avro.apache.org/docs/1.12.0/specification/)
