# M1 first local run · 2026-12-27

Windows amd64, AMD Ryzen 5 7500X3D, Go 1.27.5. Commands and parameters for the [local harness](../../bench/README.md) are tracked alongside its source.

| Check | Result |
| --- | --- |
| `go test -v -bench . -benchmem .` in `bench/fixture` | Passed. One 256-byte fixture generation run measured 85.91 ns/op and 0 allocations/op. Encoder only. |
| `go vet .` in `bench/fixture` | Passed |
| Independent Node varint scan of generator stdout | Verified all 10,000 IDs and frame boundaries in the 2,560,000-byte default corpus |
| `docker compose --profile run config -q` in `bench` | Passed |
| `docker compose build bench` | Passed in the user terminal at fc31a4a. The managed session cannot access the Docker engine. |

Default fixture SHA-256: `47a87e5ffdc9bd9eb49c820e448bff6d99e59855ec7ac9358476270e0fef7ee6`.

## First Docker smoke test (fc31a4a)

PowerShell transcript from the user's terminal reported both checks passed. The Kotlin and Go executables built, the single Kafka broker and Schema Registry were healthy, and the native run exited successfully after checking the received IDs, keys, schema prefix and payloads. The transcript omitted the final native timing lines. Do not infer Kafka throughput from this run.

| Path | Records | Avro bytes | Batch | Records/s | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Kotlin ↔ Go gRPC echo | 10,000 | 256 | 64 | 40,455 | 4.581 ms | 129.117 ms | 133.576 ms |

This short cold run includes initial stream setup and echo verification. It contains no Kafka traffic. It cannot establish sustained capacity or attribute the high tail to any particular cause.

## Warm burst results (dd7d0d3)

User ran `./smoke.ps1 -Measure` successfully on Docker Desktop. Each path used one warm-up followed by three measured bursts of 100,000 × 256-byte Avro datums. Echo used 64 records per frame, up to eight frames in flight. The producer used idempotence, all ISR acknowledgements and 5 ms linger on a single local broker. The native consumer verified all measured records after publication. See [captured counters](M1-bursts.txt).

| Mode | Records/s by round | Median records/s | p50 ms | p95 ms | p99 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| loop-echo-batch-64 | 493135 / 525085 / 627599 | 525085 | 0.857 | 1.277 | 1.532 |
| native-confirm | 461524 / 449512 / 573248 | 461524 | 58.473 | 131.931 | 139.657 |
| native-publish-then-drain | 339034 / 347124 / 375467 | 347124 | 232.493 | 241.267 | 242.953 |

Latency columns are medians of round percentiles, not pooled percentiles. Each measured burst took less than 0.30 s. Echo p99 was much lower than in the original short test, but both warm-up and corpus size changed. Kafka confirmation measures submission through asynchronous receipt, including producer queueing. The native producer previously allowed the full burst to queue. Polling started only after producer flush. The drain took 71, 60 and 85 ms respectively. No inference about concurrent consumer latency, sidecar overhead or sustained cloud throughput is warranted.

**Next** — Run `./smoke.ps1 -Compare` for a new bounded Kotlin baseline and direct versus streaming Go publication. The standalone Go callback/framing tests and runner checks with synthetic output passed. Container compilation and live validation of the new adapters are pending. Do not choose a client until those runs and sustained concurrent consumption tests are complete.
