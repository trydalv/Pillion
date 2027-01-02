# Upgrading between real releases

2 January 2027 · Versions 0.1.0-alpha.1 to alpha.5 · [Proposal](../design/SIDECAR-UPGRADES.md)

**Result.** On simulated Kafka, the sidecar was upgraded and taken back while events flowed. Every event that Kafka had confirmed arrived, and no key was out of order. Replacing the whole worker paused consuming for at most 0.6 seconds. Replacing only the sidecar took longer and left some events without a confirmation. But a failed upgrade [can look healthy](#a-failed-upgrade-can-look-healthy), and that should be repaired first. An [alert](alerts.md#a-subscription-that-does-not-come-back) now reports it. The [automatic checks](#with-every-change) now repeat the upgrade on Kubernetes for every change to the code.

## What we tried

We built the sidecar of each release from its tag, alpha.5 before it was published. The [test application](../../bench/pilot/README.md) published 300 events per second with 200 keys to 6 partitions and read them again, in order per key. It used the SDK of alpha.3 or alpha.4. The one of alpha.5 has the same code as that of alpha.4. A native Kafka client read the same events as an independent check.

Each run went from one release to the next and back: alpha.3 and alpha.4, or alpha.4 and alpha.5. With only the sidecar, we also tried alpha.1 and alpha.2 with alpha.4.

For a whole worker, the new one started first. The old one ended after the new one was ready, first the application and then the sidecar, as in Kubernetes.

## Results

| What was replaced | Runs | Longest pause in publishing | Longest pause in consuming | Without a confirmation, per run | Came twice, per run |
| --- | ---: | ---: | ---: | ---: | ---: |
| The whole worker | 12 | Up to 0.1 s | Up to 0.6 s | None of about 6,500 to 7,900 | None |
| Only the sidecar | 15 | 2.0–3.1 s | 1.2–5.9 s | 6–15 of about 5,750 | None |
| Only the sidecar, killed | 6 | 1.0–1.2 s | 12.0–12.1 s | 5–7 of about 11,700 | Up to 6 |
| Only the sidecar. The new version refused its configuration three times, and the old one came back. | 6 | 9.1–10.1 s | 10.3–13.2 s | 4–9 of about 5,450 | None |

- **Publishing.** The test application waits one second after an interruption, which is part of these pauses.
- **After a kill,** Kafka keeps the partitions for the lost sidecar until its session ends. An [earlier test](lifecycle.md) needed 45 seconds. Since then, we have [shortened the session](pod-limits.md) from 45 to 12 seconds.
- **Without a confirmation.** In one of the runs with a kill, two of these events had arrived anyway. In the other runs, none had. In our [cluster test](kubernetes.md#results) it was 20 of 189, so always check before you send one again.

The same application kept working with every sidecar that we tried:

| SDK | Sidecars |
| --- | --- |
| alpha.4 | alpha.2 to alpha.5, and alpha.1 in strict order |
| alpha.3 | alpha.3 and alpha.4 |

The release reviews had already tried alpha.2, alpha.3 and alpha.4 with the version before, [the last time](release-review-4.md#compatibility) on real Kafka with 20,000 events in each direction. New here is the change from one to the other while events flow.

## With every change

The [rehearsal](../../bench/pilot/rehearse.sh) now repeats the upgrade of whole workers on Kubernetes for every change to the code. It uses the published image and SDK of the last release, and replaces the publisher and the consumer in one step, like a commit in Git:

1. from the last release to the new version, and back
2. to both mixed pairs: the new sidecar with the old SDK, and the old sidecar with the new SDK
3. to the new version again, for the rest of the rehearsal

A native client publishes without a break, and Pillion publishes until its pod is replaced. After each step, the script checks which versions run, and waits until the new consumer has handled events from both. At the end, Kafka must have confirmed every event, and both readers must have all of them, in order per key.

The first run, on 2 January 2027, went from 0.1.0-alpha.5 to commit `c334026`:

| | |
| --- | --- |
| Events, all confirmed by Kafka | 13,505 |
| Missing, repeated or out of order | None |
| Longest time from publishing to processed, through all five changes | 0.3 s with the native publisher and 0.8 s with Pillion, in both readers |

It ran on one machine with 4 CPUs, with Kubernetes 1.37.0 in kind 0.33.0 and one Kafka broker.

To see that it notices a broken upgrade, we built two broken sidecars on purpose:

| The new sidecar | What the rehearsal did |
| --- | --- |
| Saves a position three events too far | Every rollout looked fine, but the comparison found 36 missing events. |
| Computes the identity of the schemas in another way | The first upgrade did not go on, and the rehearsal failed there. |

## A failed upgrade can look healthy

Here the application stayed alive after its subscription had ended, like a service that also does other work.

| What happened | Subscription | `sidecar_subscription_blocked` | `sidecar_streams` | Health check |
| --- | --- | ---: | ---: | --- |
| An event failed three times | `FAILED` | 1 | 0 | passes |
| Then only the sidecar was replaced | `FAILED` | **0** | 0 | passes |
| Or the whole worker was replaced | `FAILED` again | 1 | 0 | passes |
| A new sidecar had another catalog name than its application, alone or in a new worker | `FAILED` | **0** | 0 | passes |
| Then only the sidecar was replaced by a correct one | `FAILED` | **0** | 0 | passes |

Each case ran at least three times with alpha.4 and with alpha.5, always with the same result. Where the signal is 0, we had waited 45 seconds. The sidecar keeps it in memory, so a new one starts at 0. A refused subscription [never sets it](alerts.md#limits). The log has the reason once, and the log alert ends after five minutes.

- **A rollout would go on.** The health check in the template only asked whether the sidecar answers. Kubernetes would have replaced every pod. After these trials, the template got a [check for open subscriptions](worker-readiness.md).
- **Ending helps.** The test application ends when its subscription fails. With the wrong catalog name that took about one second. Kubernetes would then restart it, and the new pod would not count as available.
- **Open streams show every case.** `sidecar_streams` with the direction `subscribe` was 0 each time. An [alert](alerts.md#a-subscription-that-does-not-come-back) now uses it. It also fires for a pod that has a subscription configured and never opens it.

## Reconnecting takes too long

The SDK tries to open its subscription again at least every five seconds. The gRPC connection below it has a pause of its own, which [grows up to about two minutes](https://github.com/grpc/grpc/blob/master/doc/connection-backoff.md) with every failed attempt. Until it is over, each try fails at once.

We killed the sidecar of 20 independent clients and started it again later. Eight of them had a subscription.

| Without a sidecar for | Publishing worked again after | The subscription was open again after | The same with one more line in the SDK |
| --- | ---: | ---: | ---: |
| 10 s | 0.1–7.5 s, median 5.6 s | 1.8–10.0 s, median 7.6 s | 1.8–3.8 s |
| 20 s | 4.0–10.0 s, median 7.0 s | 5.3–11.4 s, median 8.9 s | 0.8–4.6 s |
| 45 s | 0.2–27.3 s, median 22.3 s | 1.1–27.4 s, median 21.9 s | 1.8–5.0 s |
| 90 s | 10.9–36.4 s, median 21.4 s | 13.0–30.8 s, median 25.6 s | 0.3–3.7 s |

The line is `channel.resetConnectBackoff()` before each try to open the subscription, in a copy of the SDK. It did not help the clients that only published, so they need it as well. A whole new worker does not have this problem, because its application starts with a new connection.

After these trials, the SDK got a [different repair](reconnecting.md) that also helps publishers.

## Settings that another version refuses

We ran `-action check` of every release on the same files. It needs neither Kafka nor a Secret.

| In the configuration | alpha.1 | alpha.2 | alpha.3 | alpha.4 and alpha.5 |
| --- | --- | --- | --- | --- |
| `Ordering` set to `key` | Refused | Valid | Valid | Valid |
| `OnFailure` | Refused | Valid | Valid | Valid |
| `OpenToNetwork`, for development only | Refused | Refused | Valid | Valid |
| A setting that is there twice | Valid | Valid | Valid | Refused |

So an older image may not start with a newer configuration, or the other way around. In the [template](../../deployment/confluent/README.md) they change together. We rendered it with Kustomize 5.8.1, and the worker, the preflight Job and the scaled worker name the same configuration.

## Only the sidecar has two more costs

- **Handlers that publish fail while it stops.** It takes no new events by then. This happened to three or four handlers in each of seven runs, and in one of them three more got `UNKNOWN`. The subscription went on afterwards.
- **A publish stream with nothing to send holds it up.** One open `publishAll` kept the sidecar from stopping for the full 15 seconds, and the subscription was gone for 16 to 29 seconds in seven runs. In Kubernetes, the application of a deleted pod [ends first](https://kubernetes.io/docs/concepts/workloads/pods/sidecar-containers/), which closes the stream.

## Still to be tested

- Argo CD, and then [F4 to F6](../operations/WORK-TESTS.md#f-operation) on Confluent Cloud
- Kafka that cannot be reached in the middle of a rollout
- The [combined failures](../project/VERIFICATION.md#round-2-combined-failures) while versions change, such as a handler that uses up the time a pod has to end
- A new schema version, and then the way back to an older sidecar. [Our test](compatibility.md) of this used one version of the sidecar.
- The [count of failed attempts](../operations/RECOVERY.md#failure-handling), which starts again in every new sidecar

## Limits

- Everything ran on one machine with 4 CPUs. The trials used simulated Kafka and no published images. Only the [rehearsal](#with-every-change) uses Kubernetes, real Kafka and the published release.
- Argo CD and Confluent Cloud took no part.
- The rehearsal has one pod of each kind, and both versions use the same configuration.
- The reconnect test ran once for each length, with alpha.4. Its 20 clients were in one process, each with its own connection.
- The script for the trials is not in the repository. The [rehearsal](#with-every-change) takes its place for whole workers. Nothing repeats the trials that replaced only the sidecar.
