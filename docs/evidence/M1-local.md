# M1 first local run · 2026-12-27

Windows amd64, AMD Ryzen 5 7500X3D, Go 1.27.5. Commands and parameters for the [local harness](../../bench/README.md) are tracked alongside its source.

| Check | Result |
| --- | --- |
| `go test -v -bench . -benchmem .` in `bench/fixture` | Passed. One 256-byte fixture generation run measured 85.91 ns/op and 0 allocations/op. Encoder only. |
| `go vet .` in `bench/fixture` | Passed |
| Independent Node varint scan of generator stdout | Verified all 10,000 IDs and frame boundaries in the 2,560,000-byte default corpus |
| `docker compose --profile run config -q` in `bench` | Passed |
| `docker compose build bench` | Blocked before compilation. Docker Desktop started. This managed session received permission denied on both engine pipes. |

Default fixture SHA-256: `47a87e5ffdc9bd9eb49c820e448bff6d99e59855ec7ac9358476270e0fef7ee6`.

**Next** — Run `bench/smoke.ps1` from a PowerShell terminal with Docker access. Check JVM Avro decoding, generated bindings, broker health and complete record reconciliation. No Kafka or gRPC performance has been measured. Add concurrent steady-state traffic, warmup, repetition, skew and both Go broker clients before selecting a client.
