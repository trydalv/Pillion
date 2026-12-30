# M3 local delivery evidence

Base `dbcc9b1`. The [engine](../../engine/README.md) is an isolated Go module using the M2 bindings. Its local Kafka policy is intentionally limited to the synthetic catalog and explicit sidecar identity headers. The M2 serializer gate and M1 cloud performance questions remain open.

## State tests

Windows, Go 1.27.5, from `engine/` with the module proxy disabled.

```powershell
go test -count=1 -cover -v ./internal/delivery
go vet ./internal/delivery
```

All five tests passed. Statement coverage was 96.1% in the delivery package. The deterministic PCG seeds 32 and 71 exercise 100 independent polls of 100 records across five partitions, interleaving results with offset gaps. The test checks each proposed commit against a separate completion ledger.

The 500-record case uses five windows of 100 and checks the next safe position after every window. Additional cases cover coordinator failure, retry exhaustion, assignment invalidation, stale tokens and poll limits. With 100 unacknowledged deliveries and 400 queued, 10,000 stalled dispatch checks measured zero allocations per call in that loop. This does not measure total process memory.

## Local Kafka and loopback gRPC

Run `.\engine\test.ps1` from the repository root. The first run used a disposable Confluent Platform 7.8.0 single broker, a one-partition topic, Go 1.24 Linux, grpc-go 1.71.0 and franz-go 1.18.1. The client and server share a process and communicate through a TCP loopback socket. The server uses the M2 synthetic schema ID map. No cloud, Registry or Kotlin SDK is involved.

`go vet ./...` and `go test -race -count=1 -timeout=150s -v ./...` passed. Both packages returned ok. TestKafka took 12.32 seconds. This is a correctness test and includes group startup.

- 500 broker-confirmed events in one keyed batch.
- Canceling with the first delivery outstanding released the consumer. The replacement session saw the first record and ignored a stale acknowledgement.
- The unordered subscriber drained after 100 deliveries, acknowledged in reverse order and requested retry of event 2. Reopening yielded exactly IDs 2 through 499 in sequence. Events 3 through 99 were expected duplicates.
- A second named subscription paused and resumed independently. It retried event 0 with a new token and completed all 500 events in order. Opening a second stream for an active binding was rejected.

The initial Windows PowerShell 5.1 wrapper mixed encodings and reported a missing marker after both packages passed. Using Tee-Object to initialize and append the log fixed this. Replaying the saved output with Windows PowerShell 5.1 detected the marker and rejected the empty case.

## Ownership handoff and backlog

The expanded run used a 15-second poll deadline, a new disposable broker, a second server instance in the test process and a separate group. The test held the first event without an acknowledgement and published another 16,384 events in 64 batches, each event carrying 2 KiB of header padding. After opening another subscriber for the same group, it canceled the original stream. The replacement received all 16,884 event IDs in order starting at zero. The test also sent the previous session's token to the replacement.

The largest sampled Go heap increase over the pre-backlog baseline was 2,956,016 bytes (2.82 MiB), below the test's 24 MiB budget. Samples followed forced garbage collection every 4,096 newly published events. The heap includes the test client. The 32 MiB figure describes uncompressed header values alone. This is a bounded local regression test, not a production capacity estimate.

The corrected PowerShell run produced `M3_CANCEL_OK`, `M3_HANDOFF_OK verified=16884` and `M3_KAFKA_OK published=500 replay=498 ordered=500`. TestKafka passed in 23.53 seconds. Both packages passed under the race detector, and the test container, broker, network and test image were removed.

## Remaining qualification

M3 local checks passed. M6 still needs sustained load and process memory measurements, forced ownership loss during processing, rolling multi-pod rebalances and broker failure tests. Profile the effect of a stalled partition on unrelated partitions. Verify the processing budget against the pilot's handler duration. The [M1 scaling test](M1-local.md) exercised the benchmark worker, so it cannot qualify this engine.
