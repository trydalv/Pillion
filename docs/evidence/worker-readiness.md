# Workers that say when they are not ready

2 January 2027 · After 0.1.0-alpha.5 · [How to use it](../operations/OPERATIONS.md#what-readiness-proves) · [`runWorker`](../../sdk/README.md#run-a-worker)

**Result.** The sidecar now tells Kubernetes whether the application has all its subscriptions open. On simulated Kafka, every worker that received nothing was not ready. `runWorker` ended each process as it should. On Kubernetes, a rollout of a version that never opened its subscription [stopped](#on-kubernetes), and the old pod read everything.

## Why

A pod could [look healthy](sidecar-upgrades.md#a-failed-upgrade-can-look-healthy) although it received nothing, because the health check only asked whether the sidecar answers. An [alert](alerts.md#a-subscription-that-does-not-come-back) takes about three minutes and needs Prometheus. Kubernetes can decide on its own if the sidecar tells it, and the application needs no code for that.

## What we tried

Real workers with `runWorker` and the new sidecar ran on simulated Kafka, without Kubernetes. We asked `-action=ready` about every 0.2 seconds. Each case ran twice with the same result. The cases without Kafka had two runs of 60 and 95 seconds. The times are from one run.

| Case | `ready` | The process |
| --- | --- | --- |
| The application has not started | No. `-action=probe` passes, so the application can start. | |
| A healthy worker | Yes, 1.8 s after its start | Goes on |
| It has another catalog name than the sidecar | Never | Ends with code 1 |
| The topic does not exist | Yes after 2.0 s, no after 11.9 s | Ends with code 1 |
| One event fails three times | Yes for less than half a second | Ends with code 1 |
| Then only the sidecar is replaced | No | |
| The same with `OnFailure` set to `wait`, for 75 s | Three times, each for less than half a second | Goes on |
| The sidecar is replaced, orderly or killed | Yes again within 1.5 s | Goes on |
| The application never opens its subscription, for 20 s | Never | |
| No subscription in the configuration | Always | |
| Kafka goes away for 95 s and comes back | No between 36 and 64 s, otherwise yes | Goes on |
| The worker starts while Kafka is away | Yes, 0.8 s after its start | Goes on |
| SIGTERM while three handlers work | | All three finish, then code 143 as for every JVM |
| The sidecar of alpha.5 is asked for `ready` | `unknown action`, so never | |

The missing topic is the reason for `minReadySeconds: 30` in the [template](../../deployment/confluent/worker.yaml). The pod is ready for about ten seconds before anyone can know. After that, the template needs two failed checks, five seconds apart.

## On Kubernetes

The [rehearsal](../../bench/pilot/rehearse.sh) ran once with this change, in the [automatic checks](https://github.com/trydalv/Pillion/actions/runs/53320397019/job/165127584701) of commit `9d3edff`. It used Kubernetes 1.37.0 in kind 0.33.0 and one Kafka broker in the same cluster. With one consumer and 200 events per second, it rolled out a version that never opens its subscription.

- **The rollout did not go on.** It was still waiting when we stopped looking after 45 seconds. The new application was ready, but its sidecar was not.
- **The old pod stayed ready and read everything:** all 9,112 events, none missing, repeated or out of order.
- **Going back worked.** After `kubectl rollout undo`, the same old pod was still there and ready.

## Checks that stay

- `TestReadyWhenEverySubscriptionIsOpen` opens and closes two subscriptions and asks after each step. It noticed each of four broken versions, such as one where a single open subscription is enough.
- `WorkerTest` starts real processes and sends real signals. It covers the orderly stop, a refused subscription next to a working one, a handler that never returns, a lost sidecar and mistakes in the setup. It noticed each of six broken versions, such as a missing shutdown hook or a wrong exit code.
- The rehearsal rolls out a version that says it is ready but never opens its subscription. The old pod has to stay and read everything.

## Limits

- On Kubernetes, only a version that never opens its subscription was tried. The missing topic and the other cases ran without it.
- The rehearsal asks every two seconds and has no `minReadySeconds`. The times in the worker template were only rendered, never run.
- Nothing here ran on Confluent Cloud.
- Ready says little about Kafka. A worker that cannot reach it mostly has its subscription open.
- A stopped sidecar keeps its state in memory, but the check only asks what is open now. It does not know why something is missing. The log does.
