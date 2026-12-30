# M2 interoperability check

From the repository root in PowerShell with Docker Desktop running Linux containers, run

```powershell
.\contract\test.ps1
```

The first build downloads images, compiler plugins, Go modules and Maven artifacts. No Kafka, registry, credentials or published ports are needed. The build lints the schema, checks Buf FILE compatibility, generates bindings, runs Go race tests, then runs a Kotlin coroutine client against a loopback Go peer. Look for `M2_INTEROP_OK`. Each run exports the descriptor, Go source and module metadata, JVM sources and result under `contract/build/<run>/`. Diagnostics go to `contract/interop.log`. Both paths are ignored. Go bindings and checksums are also checked in for native Go builds. After a schema change, refresh `contract/go/gen` from the successful export and review the diff. The isolated Gradle build generates Kotlin and Java bindings on each clean build.

On Linux use `docker build -f contract/Dockerfile --build-arg TEST_RUN="$(date +%s)" --output type=local,dest=contract/build/local .` with BuildKit. Use a new output directory for subsequent runs.

[events.proto](../proto/sidecar/v1/events.proto) is authoritative. The [baseline](baseline/sidecar/v1/events.proto) starts identical and guards subsequent edits. Never refresh it automatically when modifying the schema. Review a baseline update separately at release. Wire compatibility alone cannot detect a changed acknowledgement policy.

## Language-neutral exchange

These are individual ProtoJSON frame bodies in wire order for illustration. Use binary Protobuf over gRPC. Byte strings use Base64. Session IDs and tokens below are illustrative. Copy actual opaque tokens from the delivery. The server may combine or split batches.

**Publish** to `transfers`. Each line below alternates client and server, starting with the client.

```jsonl
{"open":{"name":"transfers","minor":0,"catalog":"transfers-v1"}}
{"opened":{"session":"AAAAAAAAAAAAAAAAAAAAAA==","minor":0,"limits":{"maxFrameBytes":4194304,"maxEventBytes":1048576,"maxBatchRecords":1024,"ceiling":{"records":8192,"bytesLimit":"16777216"}}}}
{"batch":{"records":[{"attempt":"1","event":{"id":"a","writer":"transfer/1","key":"","payload":"DpAD"}}]}}
{"receipts":{"records":[{"attempt":"1","outcome":"PUBLICATION_PUBLISHED"}]}}
{"drain":{}}
{"drained":{}}
```

**Subscribe** on a separate stream. The client sends open. The server sends opened and batch. The client sends results and drain. The server finishes with drained.

```jsonl
{"open":{"binding":{"name":"transfers","catalog":"transfers-v1"},"capacity":{"records":1,"bytesLimit":"4096"}}}
{"opened":{"stream":{"session":"AQAAAAAAAAAAAAAAAAAAAA==","limits":{"maxFrameBytes":4194304,"maxEventBytes":1048576,"maxBatchRecords":1024,"ceiling":{"records":8192,"bytesLimit":"16777216"}}},"ordering":"ORDERING_NONE"}}
{"batch":{"records":[{"token":"AQ==","event":{"id":"a","source":"urn:bench","writer":"transfer/1","key":"","payload":"DpAD"}}]}}
{"results":{"records":[{"token":"AQ==","outcome":"PROCESSING_SUCCESS"}]}}
{"drain":{}}
{"drained":{}}
```

## What this proves and what remains

The [catalog](fixtures/catalog.json) uses a raw key and a synthetic value subject. Empty bytes differ from an absent key or header value. An absent payload with no writer is a tombstone. Apache Avro on the JVM encodes number 7 and amount 200. The v2 reader supplies NOK for a v1 datum and reads explicit EUR from v2. The JVM constructs a reference prefix manually. Go wraps the datum exactly once, compares it to a golden vector, strips the prefix and sends the datum back. IDs 41 and 42 are local fixtures only.

The probe accepts only those vectors and tombstones. It stores up to 64 events and replays a snapshot per subscription. The event ID `simulate-unknown` triggers a test outcome. The probe serializes sends, permits one unordered subscription and simulates rejection by releasing credit. It does not exercise Kafka persistence, partition ownership, retries across restarts, dead-letter handling or a real Schema Registry. Do not deploy it or use it for throughput tests. See [protocol](../docs/design/PROTOCOL.md) and [M2 gates](../docs/evidence/M2-local.md).
