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

**Next** — Run `./smoke.ps1 -Measure` from `bench`. Review both results files. The new runner checks every expected output line. Its PowerShell capture logic passed synthetic success and missing-output tests. The revised JVM harness still needs a Docker run. Follow with concurrent steady-state traffic, skew and both Go broker clients before selecting a client.
