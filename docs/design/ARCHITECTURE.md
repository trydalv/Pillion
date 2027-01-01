# Architecture and delivery guarantees

[Home](../../README.md) · [Protocol](PROTOCOL.md) · [Operations](../operations/OPERATIONS.md) · [Milestones](../project/MILESTONES.md)

The [engineering review](../project/REVIEW.md) separates the target design below from verified behavior. The [roadmap](../project/ROADMAP.md) lists the remaining decisions before adoption.

## Direction

The maintainer set this direction on 30 December 2026. The aim is a refined, dependable way for platform teams to offer Kafka to application teams in any language.

**Decided**

- **Kafka only, in both directions.** For publishing, provide clear receipts and schema checks. For consuming, provide strict partition order, commits only after the handler succeeds, quarantine and replay, and schema checks before business code runs. Other brokers and a general application runtime are out of scope.
- **Sidecar per pod.** Each application keeps its own credentials, limits and failures. Kafka logic stays in the Go process and SDKs stay thin. A Kotlin-only organization may be better served by a shared library.
- **Growth without needless complexity.** The product can expand beyond today's scope when an addition fits the rules below.

**Rules for additions**

An addition should meet all four.

1. It solves a Kafka problem that platform or application teams have today.
2. It belongs in the sidecar. Handlers and SDKs do not become harder to use.
3. It needs no new datastore or control plane, and teams that do not use it pay nothing.
4. It ships with failure tests, measured cost and a runbook entry.

**Proposed order**

| Stage | Focus | Move on when |
| --- | --- | --- |
| 1. Solid core | Broker failure recovery, memory limits, clear logs and alerts, one internal pilot | Published per-pod limits hold in staging and the pilot |
| 2. Platform experience | Shared deployment template, safe upgrades and rollback, simple quarantine and replay tools, dashboards that answer common questions | A second team adopts it without help from the authors |
| 3. More languages | A second SDK chosen by demand, with one conformance suite for every SDK | Both SDKs pass the same delivery and failure tests |
| 4. Wider use | Other Kafka providers and more schema formats | Several months of production use and an agreed support model |

Candidates to assess against the rules include retry topics with delays, transactional consume and produce, and a shared proxy for very small services. None is committed.

**Proof before promises.** Publish the failure tests and measured per-pod limits alongside the software. Prefer a predictable limit to the highest throughput. Compare delivery behavior with [the alternatives](../../README.md#alternatives) from their current documentation before making public claims.

## Confirmed environment

- Confluent Cloud with an existing Schema Registry. Avro is the event format. A centralized Kubernetes controller already provisions topics and ACLs. Assume access exists.
- Kubernetes, Argo CD, ConfigMaps and Secrets. Plan for roughly 10–50 applications if adoption succeeds. Count replicas and subscriptions separately when estimating load.
- Kotlin dominates. Some services may use Spring. A framework-independent API and language-neutral gRPC contract are required.
- High event rates with small records. Most consumers read one topic, some several. The application must be able to choose ordered or unordered processing. Exact rates, key distribution, latency requirements and database use remain unknown.

## Decisions

| Decision | Reason and consequence |
| --- | --- |
| One Go sidecar per participating pod | Isolates workloads and keeps credentials out of application containers. Costs CPU, memory and broker connections per replica. |
| Persistent bidirectional gRPC on loopback | No application callback server. It has no sign-in, so the sidecar refuses other addresses. For development, [Mode local](../../engine/README.md#run-a-local-process) can allow them. Each current publisher stream waits for one batch of receipts. Measure the benefit and failure cost of pipelining before adding it. |
| Named publications and subscriptions | Teams choose business destinations. Platform configuration controls topics, consumer groups, limits and policy. |
| Avro payloads in Protobuf transport | Preserve the bytes expected by existing Kafka clients. Do not introduce JSON conversions or mandate a CloudEvents wrapper. |
| At-least-once delivery within retention with manual offset management | A failed handler can be retried. Duplicate deliveries are possible. No application-facing commit operation. |
| Stateless sidecar | Kafka retains the durable backlog. No local spool, Redis, extra database or new control plane. |
| Purpose-built implementation as the working direction | Direct control over small-record batching, ordering and offsets. Dapr is an alternative if the maintenance cost or benchmark results undermine this choice. |

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../assets/where-it-runs-dark.svg">
  <img src="../assets/where-it-runs-light.svg" width="840" alt="Each pod holds your application with the Pillion SDK, and its own Pillion sidecar. They talk over gRPC inside the pod. Only the sidecar holds the Kafka key. It exchanges events with Kafka, compares its schemas with the Schema Registry at start, gets its settings and keys from a ConfigMap and a Secret set by the platform team, and offers metrics, logs and traces to your monitoring.">
</picture>

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../assets/inside-pillion-dark.svg">
  <img src="../assets/inside-pillion-light.svg" width="840" alt="Inside Pillion, publishing first checks the schema and the size and then uses one producer that all calls share. Each subscription has its own consumer and its own order and retries. A subscription without order can send rejected events to a quarantine topic, if you allow it. Pillion stores nothing itself: Kafka keeps the events and the progress.">
</picture>

## Horizontal scaling

Scale whole worker pods with a stable Kafka group per subscription. Put high-volume background handlers in their own Deployment when API traffic and consumer backlog need independent scaling. Kafka owns partition distribution. KEDA is the preferred optional lag scaler for Kubernetes and is managed separately by the platform. Keep the sidecar stateless and Kubernetes-independent. Use 10k–25k records/s per worker as a test hypothesis only. See [scaling decisions, limits and rollout gates](SCALING.md).

## Ownership

The platform provides client configuration, credentials, schema lookup, connection management, retries, backpressure, offset tracking, quarantine and diagnostics. Teams define event schemas and meaning, choose the ordering requirement, supply stable identifiers and keys, complete business processing before returning success and decide how to handle duplicates. Operators and service owners agree on replay and retention policies.

A database write and a Kafka publish can fail independently. For consumers with transactional storage, a unique handler/source/event ID recorded in the same transaction as business changes can protect against duplicates. For an outgoing event coupled to a database write, evaluate a transactional outbox and relay. For external APIs, use the destination's idempotency mechanism or reconcile uncertain outcomes. First determine which pilot applications need each pattern.

## Runtime model

Use one long-lived producer per compatible security and producer configuration. Start with one consumer per active named subscription per pod. Each subscription maps to one topic and a stable group shared by all replicas of the same workload. Multiple subscriptions have independent streams, credit limits and failure handling within a shared pod budget. Independent handlers needing their own copy must use distinct groups. Keep group IDs stable across releases and unique across environments.

Open the consumer when a handler is ready. A pod without an active handler must not hold partitions indefinitely. On stream loss, stop new dispatch, bound any drain, invalidate outstanding delivery tokens, discard unresolved local state and rejoin from committed progress. A pause alone cannot recover already fetched records. Do not reuse an advanced fetch cursor after losing the application's completion state.

### Source visibility

Treat transactional visibility separately from acknowledgement and offset policy. Every business subscription requests committed reads. Open transactions can delay later records in the same partition. Test that delay under load and verify upstream transaction duration before admission. See [transaction evidence](../evidence/transactions.md). Do not assume the upstream producer is non-transactional or that a handler can undo an effect. Pin and verify the identity and writer mapping for retained records before onboarding an existing topic.

### Order and throughput

| Subscription mode | Dispatch rule | Failure behaviour |
| --- | --- | --- |
| `partition` (explicit) | One active handler per partition with parallelism across partitions. Prefetch may be bounded. | Retry the same record on a transient failure. A rejection or exhausted head blocks its partition. The current stream stops after other eligible work in the page settles. |
| `key` | One active handler per key and partition. Different keys run at the same time, even within one partition. Records without a key stay in order together within their partition. | Retry the same record while other keys continue. A rejection or exhausted head blocks its key. The sidecar sends nothing more behind it in that partition, because it could not be committed. Records behind it that were already sent still run and are delivered again. The current stream stops after the rest of the page settles. |
| `none` | Bounded concurrent handlers, including within one partition. | Later work may finish first. Bound the gap behind an unresolved record. Allow approved quarantine. |

Processing order refers to records as written within a partition, also with `key`. There is no global ordering across partitions, topics or concurrent publishers. Use consistent key bytes and compatible partitioners across languages. Order per key holds only while a key always goes to the same partition. Adding partitions to a topic can move a key, and its new records can then run before older ones that still wait in the old partition. A timed-out handler might still perform work after losing ownership. Workloads requiring strict external effects need application-level version checks or fencing as well.

In the ordered modes the current engine batches across partitions, with at most one active record per partition, or per key and partition. Never let a later item bypass a failed predecessor. Quarantine would allow that, so it needs `none`. With `partition`, more replicas cannot increase parallelism beyond available partitions. With `key`, several handlers can work on one partition, but replicas beyond the partition count still add nothing.

With `key`, a missing key is different from an empty key. Records without a key share one order because nothing shows that they are independent. The engine compares the raw key bytes and tracks keys only within the current page, so it keeps no state per key between pages. One busy key still runs one record at a time. The next page waits until every record in the current one is finished, so one slow key holds it up.

### Offset safety

1. Disable auto-commit. Track fetched records in delivery order per topic, partition and ownership epoch. Retain all fetched work or arrange an explicit safe rewind. Never truncate a poll and discard the tail.
2. Mark each record resolved only after a matching successful processing result or a confirmed, permitted durable quarantine. A buffered send, gRPC write, timeout or poll position is insufficient.
3. Advance only over the resolved prefix. For offsets 100, 101, 102, 103 with 102 outstanding, commit **102** even if 103 succeeded. After 102 succeeds, commit **104**. Work from actual fetched order because compacted or transactional logs can have numerical gaps.
4. Coalesce safe next offsets into periodic commits. Serialize commits per ownership epoch, inspect per-partition results and prevent late retries from moving offsets backwards. Bound uncommitted progress during coordinator failure. Crash recovery can repeat successful records.
5. On revocation, stop affected dispatch, drain only within the ownership deadline and commit safe progress while authorized. On ownership loss, invalidate tokens immediately and never attempt a final commit for lost partitions. Reject stale responses even after reassignment to the same pod.

**Current implementation.** The engine holds one poll at a time with BlockRebalanceOnPoll. It allows rebalancing between pages and closes the consumer on stream exit. Ordered subscriptions keep up to about 16 MiB of fetched records waiting between pages. A revocation or loss callback drops them before the partition can move, and they are neither delivered nor committed until then. Session tokens and pending attempts live in the local window. No callback cancels an external effect that has already started. Prove the ownership targets above under forced loss, including a handler completing after reassignment. See [M3 checks](../evidence/M3-local.md).

**Design goal.** Keep group maintenance independent of slow business handlers. Bound fetched bytes, queued records, outstanding delivery bytes and the unresolved window per partition and pod. Pause affected partitions at high watermarks and resume below low watermarks. Include Kafka client buffers, gRPC queues, SDK buffers and decoded Avro objects in memory tests.

## Recovery policy

- Retry failures with bounded exponential backoff and jitter. Count attempts per delivery chain. In-memory budgets reset on restart. Durable cross-restart budgets require an additional design decision.
- After the last attempt, stop the subscription and give the application its own exception. One rule covers a single bad record and a full outage, so that a failure is seen at once. A service can choose to wait and try again instead. Log every attempt, and show a blocked subscription in the metrics until it works again.
- Never let a handler that rejects everything move a whole topic into quarantine.
- For a permanently invalid record where policy allows skipping, preserve original key, value, headers, source location, subscription, event identity, schema metadata, timestamps and sanitized reason. Confirm the dead-letter topic write before resolving the source. If that write fails or is uncertain, keep the source unresolved. A crash between publish and commit can duplicate the dead letter.
- Detect missing, expired or out-of-range offsets. Set an explicit start policy for approved new subscriptions. Stop and escalate unexpected loss of progress. Do not silently reset to latest. Alert before lag exceeds retention.

## Regressions from the historical prototype

At `5901687`, `KafkaConsumer.consumeBatch` truncates a poll using `take(maxRecords)` and the empty-offset commit path can commit the poll position. Test a 500-record poll with capacity for 100. Verify all records survive interruption. `ConsumeHandler` also converts exceptions to empty results. Distinguish idle, failed and paused states. `GrpcServer` checks a configured host string while building a port-only listener. Verify the actual socket and network reachability.

## References

[Kafka delivery semantics](https://kafka.apache.org/41/design/design/) · [Kafka partition ordering](https://kafka.apache.org/41/getting-started/introduction/) · [franz-go group callbacks](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo) · [Dapr pub/sub](https://docs.dapr.io/developing-applications/building-blocks/pubsub/pubsub-overview/)
