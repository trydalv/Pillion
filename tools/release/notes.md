**This is an alpha for evaluation.** It has not run in production, and the API can still change between versions.

## What is new since 0.1.0-alpha.1

- **Order per key.** Events with the same key stay in order, while other keys run at the same time. [Choose an order](https://github.com/trydalv/Pillion/blob/v@VERSION@/sdk/README.md#choose-an-order)
- **Faster.** The sidecar and the SDK hand over more events per trip. [Comparison with a native client](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/benchmark-comparison.md)
- **Topics that Pillion did not write** can be read. [Results](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/foreign-events.md)
- **Shorter pauses** when a Kafka broker fails. [Results](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/leader-change.md)
- **Failures you can understand.** Clear error messages, a log line for each failed attempt, and alerts.
- **Metrics from outside the pod.** [Setup and limits](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/metrics-outside.md)

**Before you upgrade:**

- **A failing event now stops the subscription** after three attempts. Before, the sidecar could pause and try again without end. Set `OnFailure` to `wait` to keep trying.
- **Build your application again** with the new SDK.
- You can update the sidecar and the SDK in any order. Update both before you use something new. [Upgrade notes](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/operations/OPERATIONS.md#replay-upgrades-and-rollback)

## Install

**Kotlin SDK**, from Maven Central:

```kotlin
implementation("io.github.trydalv:pillion-kotlin:@VERSION@")
```

**Sidecar image**, for Linux on x86-64 and ARM:

```bash
docker pull ghcr.io/trydalv/pillion:@VERSION@
```

For deployments, pin the exact image:

```text
@IMAGE@
```

See [what it can do](https://github.com/trydalv/Pillion/blob/v@VERSION@/README.md#what-it-can-do), [what it cannot do yet](https://github.com/trydalv/Pillion/blob/v@VERSION@/README.md#what-it-cannot-do-yet) and [what it will never do](https://github.com/trydalv/Pillion/blob/v@VERSION@/README.md#what-it-will-never-do).

## Tests and benchmarks

All results are from local Kafka, not a cloud cluster. Each page gives the conditions and limits.

- **Load at 512 MiB:** [consuming](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/pod-limits.md) and [publishing](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/publish-limits.md)
- **Failures:** [losing a broker](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/leader-change.md), [recovery without lost records](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/M6-local.md) and [restarts](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/lifecycle.md)
- **Kubernetes:** [first run on a small cluster](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/kubernetes.md)
- **Comparison:** [native Kafka client and Pillion](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/benchmark-comparison.md)
- **Supply chain:** [reproducible builds](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/reproducible-builds.md) and [vulnerability scans](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/vulnerability-scans.md)
