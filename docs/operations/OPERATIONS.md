# Deployment and operations plan

[Home](../../README.md) · [Architecture](../design/ARCHITECTURE.md) · [Verification](../project/VERIFICATION.md)

## Delivery through Argo CD

Start with the [Confluent Cloud worker and preflight templates](../../deployment/confluent/README.md). These use standalone Kubernetes manifests and Kustomize in Git. **Integrate into the organization's shared Helm chart or application deployment template later.** Confirm the actual template and ownership before writing that adapter. No custom controller is needed. Optional [KEDA autoscaling](../design/SCALING.md) requires the separately installed KEDA operator and CRDs.

The example below illustrates a possible service declaration. It is not a deployable manifest. Topic names, group IDs and schema references are placeholders. The platform should be able to supply these mappings centrally.

```yaml
messaging:
  publishers:
    - name: payment-completed
      topic: payments.completed.v1
      writerContract: payment-completed-v1
  subscriptions:
    - name: order-created
      topic: orders.created.v1
      group: prod.payments.order-created
      ordering: partition
      profile: balanced
    - name: customer-updated
      topic: customers.updated.v1
      group: prod.payments.customer-updated
      ordering: none
      profile: high-throughput
```

Most services need one subscription. Omit unused publishers or subscriptions. A profile sets tunable count, byte, wait, concurrency, retry and compression limits. Keep ordering explicit and independent, as [`partition`, `key` or `none`](../design/ARCHITECTURE.md#order-and-throughput). Initially measure `balanced` and `high-throughput`. Defer other profiles until workloads justify them. Reject unknown config keys, duplicate names, incompatible group reuse, impossible byte limits and ordered policies that silently skip failed records.

| Input | Source and scope |
| --- | --- |
| Endpoint, registry URL, environment, group, contract mappings and policy | Versioned ConfigMap mounted into the sidecar |
| Kafka credentials | Existing Kubernetes Secret mounted read-only into the sidecar |
| Registry credentials | Separate existing Secret or distinct Secret keys with the same restricted mount |
| Application configuration | Local gRPC address and allowed logical names only |

Use verified TLS and the organization's Confluent authentication mechanism. Confirm whether API keys use SASL/PLAIN over TLS. Keep credentials out of ConfigMaps, Git, logs and examples. Do not grant the sidecar Kubernetes API access to discover secrets. Start with versioned config and coordinated rolling replacements for rotation. Verify new credentials before revoking old credentials. Pin image digests and retain the last compatible version for rollback.

See the [matching KEDA overlay and fixed-count rollback](../../deployment/scaled/README.md) and [monitoring setup](../../deployment/observability/README.md). The optional overlay targets the Confluent worker.

## Pod lifecycle

- Use native sidecar lifecycle where supported. Run non-root with a read-only root filesystem and explicit resource limits. Bind the actual gRPC socket to `127.0.0.1:7000` in a normal pod network. Do not create a Service for it. Localhost is shared by all containers in the pod. Treat those containers as trusted peers.
- Ensure the sidecar can start and accept local connections without waiting for the application to open a subscription. Use an executable loopback probe or a restricted management listener reachable by the kubelet. Do not point a pod-IP probe at a loopback-only socket.
- Startup checks local initialization. Liveness checks local progress and deadlock. Readiness reflects the workload's required capabilities. Kafka or registry downtime should surface as degraded capability and alerts without an endless restart loop. Do not require an assigned partition for readiness since some replicas can legitimately be idle.
- On application drain, the SDK stops taking new work, requests stream drain and returns events that no handler has started. Only running handlers need time to finish. Keep publication open for finishing handlers within the remaining deadline. Flush receipts, commit safe progress, leave groups and close clients. Reserve time in the pod grace period. An abrupt kill must still recover safely.
- Reuse Kafka clients. Estimate fleet costs with replicas × active subscriptions and measured broker connections per client, including deployment surge. Check the actual Confluent Cloud tier's throughput, connection, request and message limits. Stagger rollouts and jitter retries.

### What readiness proves

The probe command travels with the image. Use `rollout` with a consumer worker built from current source, `ready` with alpha.6 and `probe` before alpha.6. Change both in the same commit when going back. An unsupported action leaves the pod unready.

Kubernetes runs these checks in the sidecar container.

| Command | Passes when | Use it for |
| --- | --- | --- |
| `/sidecar -action=probe …` | The sidecar answers | `startupProbe`. The application starts after it, so it must not wait for a subscription. |
| `/sidecar -action=ready …` | The application has every configured subscription open, or none is configured | Stream diagnostics and the alpha.6 readiness probe |
| `/sidecar -action=rollout …` | Every current subscription has opened, checked its input and any quarantine topic, and joined its group | Consumer `readinessProbe` in current source. Requires at least one subscription. |

The [worker template](../../deployment/confluent/worker.yaml) starts on `probe` and waits for `rollout` before counting the pod as ready. The checks read local health state. They send no extra Kafka requests. See the [local tests and remaining gaps](../evidence/rollout-readiness.md).

- **An open stream can pass `ready` without Kafka.** The stronger check requires positive credit, successful topic discovery and a group assignment callback. A quiet topic or an empty assignment is enough. Draining, closing or replacing a stream clears its approval.
- **A successful join is historical evidence.** A brief outage after joining can leave a worker ready. Compare both revisions, receipts, fetch failures and group progress when there is backlog. Pause on a shared outage or missing evidence. Investigate a failure isolated to the candidate before restoring the last working revision in Git.
- **Keep the 30-second availability window.** The group callback can precede offset validation, fetching and handling. Readiness cannot guarantee permissions to read or write, stop an unready worker from processing events, or undo effects.
- **Publishers need a separate check.** Use `probe` for process health and confirm a synthetic write in an isolated test environment. Neither an empty subscription list nor a successful group join establishes write access.
- **Do not use it for `livenessProbe`.** Kubernetes would restart the sidecar because of a problem in the application.
- **If the application also answers requests** through a Service, an interrupted subscription takes the pod out of that Service for a moment. Keep `-action=probe` there if the two should not depend on each other, and watch the alert.
- **With `OnFailure` set to `wait`**, the subscription opens for a moment at each new attempt. Without `minReadySeconds`, that moment would be enough for a rollout to go on.

An application that only handles events should use [`runWorker`](../../sdk/README.md#run-a-worker). It ends when a subscription fails, so Kubernetes starts it again.

OPEN confirms a stream handshake. An idle replica may have no partition assigned. For a nonempty backlog compare per-partition committed offsets with broker log end and retention headroom. Alert when a required handler disappears even if in-flight work falls to zero. Verify the [lifecycle scenarios](../project/VERIFICATION.md#subscription-lifecycle) before relying on readiness to gate rollout.

The 60-second pod grace period covers application drain and sidecar termination together. The engine's 15-second timer forces gRPC stop. Producer close and telemetry shutdown follow. Measure total exit time with an unavailable broker and a stalled application before setting a shutdown budget.

## Diagnostics and response

Export Prometheus metrics, structured Go logs and OpenTelemetry traces. Propagate trace context per record through gRPC and approved Kafka headers. Use bounded dimensions such as workload, subscription, version and error class. No raw payloads, credentials, high-cardinality event IDs or customer keys in metric labels.

| Signal | First response |
| --- | --- |
| Lag or oldest unprocessed age rising | Compare handler latency, retries, credits, hot partitions and broker throttling. Escalate before retention is exhausted. |
| No progress on one ordered partition | Identify the failing record via authorized metadata. Repair the handler or dependency. Resume under the agreed ordering policy. |
| `sidecar_subscription_blocked` is 1 | The subscription stopped or waits. Read the reason in the log line `subscription_stopped` or `subscription_waiting`. |
| `SidecarSubscriptionNotOpen` fires | The pod runs, but its application has not had the subscription open for two minutes. Stop a rollout that is going on. Read the error in the log of the application and `subscription_stopped` in that of the sidecar. Correct the cause and restart the application, because a new sidecar alone does not start the subscription again. With the [readiness check](#what-readiness-proves), a rollout stops before this fires. |
| Subscription stopped with `HandlerFailed` | One event failed three times, was not finished in time three times or was rejected. Follow the blocked event steps below. |
| `subscription_missing` in the log | The application did not open its subscription again within 30 seconds after an interruption. Usually a handler never returns. Take a thread dump, then restart the pod. |
| `kafka_unreachable` in the log | A subscription waits for Kafka. Check the address, the network and the TLS settings. |
| Many handlers failing | Each event gets three attempts, and then the subscription stops or waits. Diagnose the dependency. Avoid bulk dead-lettering. |
| `subscription_stopped` in the log | The line gives the reason, such as a missing topic. The application got the same one. Correct the cause and start the subscription again. |
| Authentication or registry failures | Check the affected credential and config version. Distinguish lookup outage, incompatible writer and malformed datum. |
| Unknown publish outcomes | Reconcile using stable event identities. Do not blindly republish a batch. |
| Rebalance or connection spikes | Check rollout surge, pod restarts, throttling and group churn. Halt the rollout if limits are at risk. |
| Dead-letter write failure | Keep source progress blocked. Restore the approved destination and verify receipt before advancing. |

**Why a subscription ended.** The sidecar logs one line for each. `subscription_closed` is a normal end, because the application asked for it or went away. `subscription_interrupted` means that the SDK reconnects by itself, and it comes at most once a minute for the same reason. `subscription_stopped` needs somebody to act.

**Blocked event.** An event that fails three times, is not finished within `PageSeconds` three times, or is rejected without quarantine, blocks its partition. The sidecar logs each attempt as `handler_failed` with the subscription, partition, offset, attempt and type of the exception, or `TIMEOUT`. More than 30 of these in ten seconds are left out, and `handler_failed_more` says so. After the last attempt it logs `record_blocked`, sets the metric `sidecar_subscription_blocked` to 1 and sends nothing more behind the event in its partition. The example [alerts](../../deployment/observability/README.md) cover both. Events that already wait in the application, up to 64, still run. Earlier events and the other partitions of the current page can finish. The sidecar then logs `subscription_stopped` and ends the stream. The SDK sets the subscription to FAILED, throws `HandlerFailed` with the handler's own exception as its cause, if there was one, and does not reconnect. With more than one pod, Kafka can move the partition to another pod, where the same event can fail again.

1. Find the event by its partition and offset. The log contains neither the key nor the event ID. The application has the ID in `HandlerFailed.eventId`.
2. Repair the handler or the dependency. If the event itself is the cause, deploy a handler that can finish it. The sidecar never skips it, unless the handler rejects it and [quarantine](RECOVERY.md#operating-policy) is configured. That needs `none`.
3. Start the subscription again, for example by restarting the pod.

Delivery resumes at the first blocked event in the partition. With `key` and `none`, events that had already finished behind it are delivered again. That does not happen with `partition`, where nothing behind the failed event has run. Handlers must recognize repeats by source and event ID. Do not reset offsets to get past the event.

With [`OnFailure` set to `wait`](RECOVERY.md#operating-policy), step 3 is not needed. The sidecar logs `subscription_waiting`, and the subscription tries the event again every 30 seconds.

Build a developer dashboard for rates, failures, latency, lag, retry and replay status. Build a platform dashboard for fleet versions, memory, queue bytes, outstanding work, paused partitions, commits, reconnects, auth and broker health. Alert on event age, no progress, unresolved publication outcomes and abnormal dead-letter rates using pilot-derived thresholds.

## Adding partitions

Pillion behaves like any other Kafka consumer here. Two things can surprise you:

- **The subscription can stop.** A new partition has no saved position. With `MissingOffset` set to `stop`, the default for Confluent, every subscription to that topic ends with `the group has no saved position`. This happens within about five minutes, because the Kafka client looks for changes that often.
- **Keys can move.** The partition of a key depends on the number of partitions. New events of a key can then run before older ones that still wait in the old partition.

To add partitions without a stop:

1. Set `MissingOffset` to `earliest` for every subscription to the topic, and roll that out.
2. If a handler relies on order, pause publishing and wait until the group has no lag.
3. Add the partitions, and restart the publishers so that all of them use the new number. Then resume publishing.
4. Check that the group has a saved position in every new partition. One without events may not get one yet.
5. Set `MissingOffset` back to `stop`.

If a subscription has already stopped, start with step 1. Nothing is lost while the topic still holds the events. The old partitions continue where they were, and the new ones are read from their start. A [test](../../engine/added_partitions_test.go) covers both settings on simulated Kafka.

Kafka cannot reduce the number of partitions again.

## Replay, upgrades and rollback

Follow the [recovery procedure](RECOVERY.md) and verify the operator workflow before production. Scope by subscription and record, review data access, preview counts, retain original identities and rate-limit replay. Reconcile results and duplicates. Do not assume publishing back to a shared source affects only one consumer. Agree on a targeted recovery path before replaying. Dead-letter data needs appropriate access controls and retention.

Canary with synthetic inputs or an isolated group and side-effect-free sink. Never run two live groups against the same business effects without explicit duplicate protection. For migration, drain the old owner, preserve reviewed group progress and verify the starting position. Roll back through Git and Argo CD using compatible schemas, SDKs and group IDs. Verify resumed processing and reconciliation. Do not reset offsets as a generic rollback step.

### Which versions work together

The platform updates the sidecar and each team updates its SDK, so the two differ for a while. **Update them in any order, one release at a time.** Each release should work with the one before it, in both directions, and its notes name the exceptions. This is our aim for the alpha versions, not a promise. The promise comes with version 1.0.

| SDK | Sidecar | Tried |
| --- | --- | --- |
| The next version | 0.1.0-alpha.6 | [With every change to the code](../evidence/sidecar-upgrades.md#with-every-change), on Kubernetes while events flow |
| 0.1.0-alpha.6 | The next version | The same |
| alpha.6 | alpha.5 | The same, [before the release](../evidence/release-review-6.md#compatibility) |
| alpha.5 | alpha.6 | The same |
| alpha.4 | alpha.2 to alpha.5, and alpha.1 in strict order | [Once](../evidence/sidecar-upgrades.md#results), on simulated Kafka |
| alpha.3 | alpha.3 and alpha.4 | The same |

Other combinations may work, but nobody has tried them. What to know about single versions:

- **Readiness** depends on the sidecar version. Restore the [matching probe](#what-readiness-proves) with its image on rollback.
- **The configuration** can name a setting that [another version refuses](../evidence/sidecar-upgrades.md#settings-that-another-version-refuses). Run `-action check` of both images before a rollout.
- **Older versions** have the exceptions below.

**Handler failures after 0.1.0-alpha.1.** Update the sidecar and the SDK in any order. With both, a handler that throws gets two more attempts before the subscription stops. If only one of them is new, the first exception still ends the subscription, except `RetryEvent`. In the older version, five failing events within ten seconds paused the subscription and it then tried again without end. It now stops. Set `OnFailure` to `wait` for a service that relied on this. An older sidecar does not start with that setting.

**Events that do not finish in time, after 0.1.0-alpha.2.** The older sidecar delivered such an event again without end. The new one stops the subscription after the third time, and the application sees `HandlerFailed`, or `StatusException` with the SDK of alpha.2. Before updating, look for `poll processing expired` in the log. If it is there, make the handler faster, lower `PollRecords` or raise `PageSeconds`. A subscription whose quarantine topic does not exist now stops when it starts, not at the first rejected event.

**A setting that is there twice, after 0.1.0-alpha.3.** The older sidecar used the last one without a word, which can change the order of a subscription. The new one does not start, and names the setting and the line. To check a file before the update, run the new image with `-action check` and the path of the file.

**Switching to order per key.** An application needs a newer SDK than 0.1.0-alpha.1 before its sidecar is set to `key`. That version does not know the value and ends the subscription with `Check failed.` before it handles an event. The sidecar of that version does not start with `key` in its configuration.

1. Deploy the application with the new SDK. If it requires an order, use `requireOrder = EventOrder.KEY`, which accepts both `partition` and `key`. An application that still requires partition order refuses `key`. If the subscription uses `none` today, set `requireOrder` only after step 3, because the SDK refuses `none` when an order is required.
2. Deploy the new sidecar with the ordering it has today.
3. Set `Ordering` to `key`. If the subscription used `none`, remove `QuarantineTopic`, because the sidecar does not start with both. A rejected event then stops the subscription instead of moving to quarantine.

To roll back, set `Ordering` to `partition` before returning to an older SDK or sidecar. Adding partitions to a topic can move a key to another partition, where its new events can run before older ones that still wait. If that order matters, pause publishing until the group has caught up and then add the partitions.

## References

[Confluent Cloud client setup](https://docs.confluent.io/cloud/current/client-apps/config-client.html) · [Cluster limits](https://docs.confluent.io/cloud/current/clusters/cluster-types.html) · [Pod networking](https://kubernetes.io/docs/concepts/workloads/pods/) · [Sidecar lifecycle](https://kubernetes.io/docs/concepts/workloads/pods/sidecar-containers/) · [Kubernetes Secrets](https://kubernetes.io/docs/concepts/configuration/secret/)
