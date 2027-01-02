# Sixth release review

2 January 2027 · [Fourth](release-review-4.md) and [fifth review](release-review-5.md) · [How to release](../operations/RELEASING.md)

What `0.1.0-alpha.6` would ship, compared with `0.1.0-alpha.5`.

**Result.** Nothing found here blocks an alpha for evaluation. The [steps before the tag](#before-the-tag) are still open.

## Vulnerabilities

GitHub scanned the Go code, and the SDK's libraries and build plugins, on 2 January with the [usual tools](vulnerability-scans.md), for the last merge before this review. The scan passed. The image was not scanned. It contains the same libraries as before, and the weekly scan reads it after the release.

## Libraries and licenses

No library was added, removed or updated in the sidecar or the SDK. The lock files and the dependency inventory are the same as in alpha.5.

## Compatibility

The protocol did not change. Both mixed combinations ran with the [test application](../../bench/pilot/README.md) on one real Kafka broker. The new parts were built from commit `c334026`. The sidecar of alpha.5 came from the published image, and its SDK from Maven Central.

| Sidecar | SDK | Result | `-action=ready` |
| --- | --- | --- | --- |
| `0.1.0-alpha.5`, as published | New | 20,000 events arrived once, and every key was in order. | Never passes, because this sidecar does not know it |
| New | `0.1.0-alpha.5`, as published | The same | Passes while the subscription is open. So the new check also works with an application that still has the old SDK. |

In both, an event that always failed stopped the subscription after three attempts. After the repair, all 1,000 events of that run had arrived, one of them twice. A native client read the same events as an independent check. Everything ran as processes on one machine.

The [rehearsal](sidecar-upgrades.md#with-every-change) now also upgrades from the published alpha.5 to the new version and back, on Kubernetes and while events flow. It includes both mixed pairs. In its first run, all 13,505 events arrived once and in order.

## Behavior that changed

- The sidecar answers a [new check](../operations/OPERATIONS.md#what-readiness-proves), `-action=ready`. What `-action=probe` says is the same as before.
- The [worker template](../../deployment/confluent/worker.yaml) uses the new check. It waits 30 seconds instead of 10 before a new pod counts as available. With an older image, such a pod never becomes ready.
- While the sidecar is away, the SDK [tries to connect every second](reconnecting.md). Before, the pauses grew up to about two minutes.
- A connection that closes while a subscription opens no longer ends that subscription. An `UNKNOWN` from the sidecar itself still does.
- There is a [new alert](alerts.md#a-subscription-that-does-not-come-back). It also fires for a pod that never opens a subscription in its configuration.
- The SDK has a new function, [`runWorker`](../../sdk/README.md#run-a-worker). Nothing was removed from the SDK.

The protocol and the settings of the sidecar did not change.

## Before the tag

1. The checks on `main` have to be green on the commit that gets the tag.
2. The maintainer has to agree to publish.

## Known gaps

- It has not run with Confluent Cloud, in production or on a Mac.
- On Kubernetes, the new check was tried with normal upgrades and with a version that [never opens its subscription](worker-readiness.md#limits).
- The reconnect was only measured on [simulated Kafka](reconnecting.md#limits).
- The [highest throughput](throughput.md) was measured with the new code. It was not compared with alpha.5. Nothing changed in how the sidecar moves events.
- The image is not signed.
- The API can still change.
- While Kafka cannot be reached, only the log says so. An alert from Prometheus is on the [roadmap](../project/ROADMAP.md).
