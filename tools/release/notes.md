**This is an alpha for evaluation.** It has not run in production, and the API can still change between versions.

## What is new since 0.1.0-alpha.4

A handler can exhaust its retries just as Kafka stops confirming a write on another partition. Pillion now preserves the failed event's token and applies the subscription's stop or wait policy. An uncertain commit or quarantine write remains visible and can still lead to redelivery.

- Updating a retry count preserves the other counts. At 1,000 unresolved positions, a failure at another position stops the subscription with `RESOURCE_EXHAUSTED`. Check ownership and group offsets before restarting.
- A replacement topic starts with fresh rejection history. The offline replay preview checks the complete generated identity. Operators still verify the original topic ID.
- The pilot fingerprints supplied IDs even when the source is `kafka`. It reports attempts, unique identities and native Kafka positions separately. It also checks both sides of the size limit.

## Before upgrading

- Update metric queries. Publication outcomes use `operation="publish"`. Refusal diagnostics now use `operation="publish_problem",result="refused"`. A blocked subscription needs committed progress before the gauge clears.
- For count-only comparisons, set the same fresh `COUNT_RUN` on both readers, use new consumer groups and allow topic description. Set both image digests in the Confluent overlay.
- The wire format and public SDK API are unchanged. See the [release review](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/release-review-5.md) and [recovery guide](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/operations/RECOVERY.md).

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

The linked benchmarks describe earlier local tests. See the release review for the checks specific to this version.

- **Load at 512 MiB:** [consuming](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/pod-limits.md) and [publishing](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/publish-limits.md)
- **Failures:** [losing a broker](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/leader-change.md), [recovery without lost records](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/M6-local.md) and [restarts](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/lifecycle.md)
- **Kubernetes:** [first run on a small cluster](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/kubernetes.md)
- **Comparison:** [native Kafka client and Pillion](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/benchmark-comparison.md)
- **Supply chain:** [reproducible builds](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/reproducible-builds.md) and [vulnerability scans](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/vulnerability-scans.md)
