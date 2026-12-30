**This is an alpha for evaluation.** It has not run in production, and the API can still change between versions.

## Install

**Kotlin SDK**, from Maven Central:

```kotlin
implementation("io.github.trydalv:pillion-kotlin:@VERSION@")
```

**Sidecar image**, for Linux x86-64:

```bash
docker pull ghcr.io/trydalv/pillion:@VERSION@
```

For deployments, pin the exact image:

```text
@IMAGE@
```

See [what is supported](https://github.com/trydalv/Pillion/blob/v@VERSION@/README.md#what-is-supported) and [what to know before you try it](https://github.com/trydalv/Pillion/blob/v@VERSION@/README.md#know-before-you-try-it).

## Tests and benchmarks

All results are from local Kafka, not a cloud cluster. Each page gives the conditions and limits.

- **Load at 512 MiB:** [consuming](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/pod-limits.md) and [publishing](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/publish-limits.md)
- **Failures:** [losing a broker](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/coordinator-loss.md), [recovery without lost records](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/M6-local.md) and [restarts](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/lifecycle.md)
- **Comparison:** [native Kafka client and Pillion](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/worker-benchmark.md)
- **Supply chain:** [reproducible builds](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/reproducible-builds.md) and [vulnerability scans](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/vulnerability-scans.md)
