**This is an alpha for evaluation.** It has not run in production, and the API can still change between versions.

## What is new since 0.1.0-alpha.3

This version mostly repairs what a second reviewer found. [Each finding, and what became of it](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/second-opinion.md)

- **Every failure counts.** An event that failed shortly before the time limit could come back without end. Now this stops the subscription after three attempts too. [What changed](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/unfinished-events.md#what-alpha-3-still-missed)
- **No handler starts too early.** The sidecar checks the topics before it delivers the first event, not beside it.
- **A setting that is there twice is refused** and named. Before, the last one won without a word, which could change the order of a subscription.
- **A stricter test application** for trying Pillion on your own cluster. Its report only says OK for a complete test, and with a real topic it can read but never write. [How to use it](https://github.com/trydalv/Pillion/blob/v@VERSION@/bench/pilot/README.md)

**Before you upgrade:**

- **Check your configuration files.** The new sidecar does not start with a setting that is there twice. Run the new image with `-action check` and the path of the file to find out.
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
