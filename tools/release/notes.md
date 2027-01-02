**This is an alpha for evaluation.** It has not run in production, and the API can still change between versions.

## What is new since 0.1.0-alpha.5

This version is about subscriptions that stay open, or say so when they do not. [What it supports now and what comes later](https://github.com/trydalv/Pillion/blob/v@VERSION@/README.md#subscriptions-that-recover-or-say-so)

- **A rollout stops by itself.** The sidecar has a new check, `-action=ready`. It passes only while the application has every configured subscription open. With it, Kubernetes keeps the old pods when a new version cannot open its subscriptions. [What it proves](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/operations/OPERATIONS.md#what-readiness-proves)
- **One function for a whole worker.** `runWorker` in the SDK runs a process that only handles events. It stops in an orderly way, and ends with an error when a subscription fails, so that Kubernetes starts it again. [How to use it](https://github.com/trydalv/Pillion/blob/v@VERSION@/sdk/README.md#run-a-worker)
- **The SDK reconnects within seconds.** After the sidecar was away, publishing works again within about a second and subscriptions open within about six. Before, both could take more than half a minute. [Measurements](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/reconnecting.md)
- **A killed sidecar no longer ends a subscription for good.** `subscribe` could fail with `UNKNOWN: channel closed` when the sidecar was killed. Now the SDK opens it again.
- **A new alert**, `SidecarSubscriptionNotOpen`, for a pod that has not had its subscription open for two minutes. [Details](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/alerts.md#a-subscription-that-does-not-come-back)

## Before upgrading

- **Update the sidecar image before you use the new check, or together with it.** An older sidecar does not know `-action=ready`, so the pod never becomes ready. The [template](https://github.com/trydalv/Pillion/blob/v@VERSION@/deployment/confluent/worker.yaml) now uses it. If you go back to an older image, go back to its probe as well.
- **Keep `minReadySeconds` from the template.** A missing topic only shows after about ten seconds.
- **List only the subscriptions that an application uses.** The check and the new alert count every configured one.
- **Update the SDK to get `runWorker` and the faster reconnect.** Both are only in the SDK. Applications need no change for the reconnect.
- You can update the sidecar and the SDK in any order, from alpha.5. We [tried it](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/sidecar-upgrades.md#with-every-change) on Kubernetes while events flow, and the way back. The protocol and the configuration are unchanged. See the [release review](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/release-review-6.md).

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
- **Subscriptions:** [readiness and `runWorker`](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/worker-readiness.md) and [reconnecting](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/reconnecting.md)
- **Kubernetes:** [first run on a small cluster](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/kubernetes.md)
- **Comparison:** [native Kafka client and Pillion](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/benchmark-comparison.md)
- **Supply chain:** [reproducible builds](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/reproducible-builds.md) and [vulnerability scans](https://github.com/trydalv/Pillion/blob/v@VERSION@/docs/evidence/vulnerability-scans.md)
