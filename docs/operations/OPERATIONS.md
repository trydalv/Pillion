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

Most services need one subscription. Omit unused publishers or subscriptions. A profile sets tunable count, byte, wait, concurrency, retry and compression limits. Keep ordering explicit and independent. Initially measure `balanced` and `high-throughput`. Defer other profiles until workloads justify them. Reject unknown config keys, duplicate names, incompatible group reuse, impossible byte limits and ordered policies that silently skip failed records.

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

### What readiness currently proves

The worker template checks local gRPC health. It has no application readiness probe. The sidecar can report SERVING before Kafka assigns partitions, after a required subscription exits or during a broker outage. Registry resolution happens at startup, so an unavailable registry can block a replacement pod even while old pods continue with pinned mappings.

Use the Kotlin [subscription state example](../../sdk/README.md#supervise-a-worker) for the application readiness check. Declare the required names in the application. A missing name, CONNECTING, DRAINING, RECONNECTING, FAILED or STOPPED means that stream is unavailable. Report terminal failure immediately. Treat reconnecting as recoverable and observe its duration. Keep broker outages out of liveness probes. A service may keep endpoints with independent capabilities available.

OPEN confirms a stream handshake. An idle replica may have no partition assigned. For a nonempty backlog compare per-partition committed offsets with broker log end and retention headroom. Alert when a required handler disappears even if in-flight work falls to zero. Verify the [lifecycle scenarios](../project/VERIFICATION.md#subscription-lifecycle) before relying on readiness to gate rollout.

The 60-second pod grace period covers application drain and sidecar termination together. The engine's 15-second timer forces gRPC stop. Producer close and telemetry shutdown follow. Measure total exit time with an unavailable broker and a stalled application before setting a shutdown budget.

## Diagnostics and response

Export Prometheus metrics, structured Go logs and OpenTelemetry traces. Propagate trace context per record through gRPC and approved Kafka headers. Use bounded dimensions such as workload, subscription, version and error class. No raw payloads, credentials, high-cardinality event IDs or customer keys in metric labels.

| Signal | First response |
| --- | --- |
| Lag or oldest unprocessed age rising | Compare handler latency, retries, credits, hot partitions and broker throttling. Escalate before retention is exhausted. |
| No progress on one ordered partition | Identify the failing record via authorized metadata. Repair the handler or dependency. Resume under the agreed ordering policy. |
| Many handlers failing | Pause or reduce delivery, diagnose the dependency and probe recovery. Avoid bulk dead-lettering. |
| Authentication or registry failures | Check the affected credential and config version. Distinguish lookup outage, incompatible writer and malformed datum. |
| Unknown publish outcomes | Reconcile using stable event identities. Do not blindly republish a batch. |
| Rebalance or connection spikes | Check rollout surge, pod restarts, throttling and group churn. Halt the rollout if limits are at risk. |
| Dead-letter write failure | Keep source progress blocked. Restore the approved destination and verify receipt before advancing. |

Build a developer dashboard for rates, failures, latency, lag, retry and replay status. Build a platform dashboard for fleet versions, memory, queue bytes, outstanding work, paused partitions, commits, reconnects, auth and broker health. Alert on event age, no progress, unresolved publication outcomes and abnormal dead-letter rates using pilot-derived thresholds.

## Replay, upgrades and rollback

Follow the [recovery procedure](RECOVERY.md) and verify the operator workflow before production. Scope by subscription and record, review data access, preview counts, retain original identities and rate-limit replay. Reconcile results and duplicates. Do not assume publishing back to a shared source affects only one consumer. Agree on a targeted recovery path before replaying. Dead-letter data needs appropriate access controls and retention.

Canary with synthetic inputs or an isolated group and side-effect-free sink. Never run two live groups against the same business effects without explicit duplicate protection. For migration, drain the old owner, preserve reviewed group progress and verify the starting position. Roll back through Git and Argo CD using compatible schemas, SDKs and group IDs. Verify resumed processing and reconciliation. Do not reset offsets as a generic rollback step.

## References

[Confluent Cloud client setup](https://docs.confluent.io/cloud/current/client-apps/config-client.html) · [Cluster limits](https://docs.confluent.io/cloud/current/clusters/cluster-types.html) · [Pod networking](https://kubernetes.io/docs/concepts/workloads/pods/) · [Sidecar lifecycle](https://kubernetes.io/docs/concepts/workloads/pods/sidecar-containers/) · [Kubernetes Secrets](https://kubernetes.io/docs/concepts/configuration/secret/)
