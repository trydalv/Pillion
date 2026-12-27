# M2 contract evidence

Base commit `1f2a3ba` includes the merged M1 plan and benchmark. This work runs independently of Kafka. M1 pilot throughput, latency and live scaling qualification remain open.

## Offline checks

From `contract/go` with `GOPROXY=off`, these passed on Windows.

```powershell
go test -count=1 ./session
go vet ./session
go test -run '^$' -fuzz FuzzPrefix -fuzztime=2s -parallel=2 ./session
```

Checks cover both credit dimensions, shrinking below current usage, invalidation, reconnect, duplicate tokens, drain and binary framing. A deterministic randomized test exercises 10,000 window transitions. The framing fuzz run completed 140,209 executions. A separate catalog test derives both Avro byte vectors from signed integers and a string and checks the documented Base64 payload.

## Docker check

Run [test.ps1](../../contract/test.ps1) from the repository root. See the [test guide](../../contract/README.md) for generated outputs and fixture limitations. Buf lint, FILE comparison against the initial baseline and descriptor generation passed.

The local Docker Desktop run completed successfully. Go and JVM bindings were generated, Go race tests passed for the session and probe packages and the Kotlin client completed the loopback exchange. The exported result was

```text
PASS partial publication and explicit uncertainty
PASS Avro evolution, nulls, retry identity, duplicate result, drain
PASS invalid opening, unknown catalog, impossible window and unsupported outcome
M2_INTEROP_OK
```

The Go sources and module checksums were copied from this run. The independent catalog vector test was added during that build and verified separately on Windows. The Dockerfile now also copies the fixture catalog into the Go test stage. The run did not contact Confluent Cloud or verify company serializer settings.

## Before freezing v1

1. Obtain a synthetic record from an existing JVM producer using its configured serializer and a matching consumer test. Confirm the key serializer, value prefix or header format, subject naming, schema references, logical types and any registry rules. Do not copy credentials or real business data.
2. Check both serialization directions, nulls and reader evolution with those settings. Document how CI builds, verifies and distributes immutable catalogs. Decide how to handle a writer outside the catalog during rolling upgrades.
3. Confirm event identity propagation, ordering requirements, payload validation policy and size limits against the pilot workload. Compare validation overhead using representative data.
4. Run the [interop suite](../../contract/README.md) on the candidate release. Only then tag a baseline. Leave production delivery, commit sequencing and rebalance tests to M3.
