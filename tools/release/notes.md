**This is an alpha for evaluation.** It has not run in production, and the API can still change between versions.

## What is new since 0.1.0-alpha.2

- **An example for the first hour.** One command starts Kafka and Pillion, and the application runs in your editor. [Try it](https://github.com/trydalv/Pillion/blob/v@VERSION@/examples/orders/README.md)
- **It stops in every case.** An event that never finishes, or cannot go to quarantine, no longer comes back without end. [What changed](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/unfinished-events.md)
- **An image for ARM**, such as Apple computers with Docker. The same name works everywhere.
- **Faster on quiet topics.** A pod that takes over partitions starts to read within about a second instead of five. [Results](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/quiet-topics.md)
- **Easier to find out what is wrong.** The log and a metric say which version runs. The log also says when Kafka cannot be reached and when an application does not come back.

**Before you upgrade:**

- **A handler that is always too slow now stops the subscription** after three attempts. Look for `poll processing expired` in the log first. If it is there, make the handler faster or adjust the limits.
- **Check your quarantine topics.** A subscription whose quarantine topic does not exist no longer starts.
- You can update the sidecar and the SDK in any order. [Upgrade notes](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/operations/OPERATIONS.md#replay-upgrades-and-rollback)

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
