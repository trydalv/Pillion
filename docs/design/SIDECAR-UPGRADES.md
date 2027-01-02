# Sidecar upgrades and live configuration

[Architecture](ARCHITECTURE.md) · [Current operating procedure](../operations/OPERATIONS.md#replay-upgrades-and-rollback) · [Evidence and test plan](../evidence/sidecar-upgrades.md)

**Proposal for discussion.** Can the platform patch Pillion while applications keep working, try the replacement and recover automatically if it fails? Start with a rolling replacement of whole worker pods. Keep the working release available while the candidate proves as much as it can in isolation. Then measure whether retaining the application process justifies a second deployment method.

A running JVM, an available service and uninterrupted delivery are three different outcomes. A JVM can survive a sidecar restart while a subscription stays failed. A service can remain available through other replicas while one partition waits for a new owner. Report each outcome separately.

## Who owns the change?

The platform owns the release, deployment sequence, credentials, rollback decision and audit history. Pillion validates the Kafka configuration, drains work, reports outcomes and exposes its active revision. The application continues to use logical names and handles duplicate business effects and uncertain publications. Keep broker credentials and physical routing choices out of the SDK.

Keep one sidecar per pod. The engine needs no Kubernetes API access, self-updater, persistent spool or additional control plane. Do not add an administration RPC to the loopback messaging service. Topic and ACL provisioning stay with the existing platform. Live replay remains a separate operation.

## Choose the smallest safe change

| Approach | What stays running | Cost and limitations | Recommendation |
| --- | --- | --- | --- |
| Roll worker pods with the same application image | Other healthy replicas, subject to capacity | Restarts the application process in each replaced pod. Needs surge capacity and can cause rebalances. | Qualify first with the existing Deployment. |
| Reload a limited set of settings in Go | Application and sidecar | Needs explicit activation boundaries and a safe restart path after a rejected revision. | Prototype for high-value operational settings. |
| Replace the native sidecar image in an existing pod | Application process | Local gRPC becomes unavailable during replacement. The old process is gone if the new image fails. | Investigate after measuring normal rollouts. |
| Run an active and a standby sidecar in one pod | Potentially the local endpoint | Needs two slots, endpoint coordination, exclusive ownership and resources for both versions. Existing streams still need to drain. | Defer under the current architecture. |

Kubernetes permits changing a [native sidecar image on a Pod](https://kubernetes.io/docs/concepts/workloads/pods/sidecar-containers/) independently. [Pod updates](https://kubernetes.io/docs/concepts/workloads/pods/) restrict changes to other fields, including volume references. Editing a [Deployment's pod template](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/) creates replacement pods. A direct Pod patch alone leaves future pods on the template's version. An independent upgrade therefore needs a platform strategy for replacements, drift and rollback before it can be used across a fleet.

[OpenKruise SidecarSet](https://openkruise.io/docs/user-manuals/sidecarset) illustrates the two-slot alternative. Two Pillion processes cannot both serve the current loopback address independently. Each keeps its own subscription ownership map. A switched endpoint would still leave old gRPC streams and possible late handler effects to account for.

## Decide before deployment

A future read-only change planner could compare the active and proposed releases in CI. It should report affected bindings, required coordination, rollback conditions and reasons to refuse. Evaluate the entire diff together. A safe tuning change must never hide a migration in the same revision.

| Change | Proposed treatment | What to protect |
| --- | --- | --- |
| `WarnAgeSeconds`, trace sampling | Reload at the next observation, with a replaceable sampler if needed | Preserve warning history and validate the exporter configuration. |
| `PollRecords`, `PageSeconds` | Apply to future polls or operations | Keep the deadline and limits of work already admitted. Check the publish path too, which uses the same deadline setting for sending receipts. |
| Producer batching, Kafka credentials or client transport | Prepare compatible replacement clients or roll pods | Drain the shared producer and account for every affected subscription. Budget temporary connections and memory. |
| Registry credentials | Verify all pins with the new credentials before activation | Ensure a cold start works. A warm process can keep running through a registry outage. |
| Same-cluster bootstrap address | Verify the cluster independently before changing seeds | Update existing clients and defaults for future clients. Refuse a different or unverifiable identity for this operation. |
| Ordering, `OnFailure`, quarantine policy | Review, drain and reopen the affected subscription | Validate SDK capabilities, unresolved work and the consequences of skipping a record. |
| Writer catalog | Coordinate application and engine | Prepare readers for every retained writer before enabling a new writer. Check rollback readers too. |
| Destination, subscription topic, group, `Source` or `MissingOffset` | Require a migration or explicit operational review | Protect routing, identity, starting positions and ordering. |
| Listen address, network exposure, mode, executable | Replace under platform control | Enforce the production security boundary and compatible startup settings. |

For example, lowering `PollRecords` could wait for the next poll. Changing `payment-completed` from `payments.completed.v1` to `payments.completed.v2` in the same edit should make the entire change wait for migration review. A matching [catalog ID](PROTOCOL.md#catalog-id-for-a-pinned-topic) proves agreement on writer mappings. Two unrelated topics can share those mappings.

### Configuration activation inside one process

Today the [engine](../../engine/main.go) loads its configuration at startup. The [deployment](../../deployment/confluent/config/kustomization.yaml) generates a content-hashed ConfigMap. Keep that versioned baseline for cold starts. Consider a separate, platform-managed mounted file only for settings explicitly allowed to change at runtime.

1. Parse a complete candidate with the existing strict validation. Reject unsupported fields, stale revisions and concurrent changes based on an older active revision. Serialize activation.
2. Build an immutable snapshot. Prepare any clients and pins before making the snapshot visible. Keep the old snapshot serving on failure and close unused candidate resources.
3. Apply each setting at its declared boundary. Keep routing, producer and writer map together for the lifetime of admitted work. Drain all affected streams before a change that forbids overlap.
4. Expose desired, active and rejected revisions separately. Log the decision and non-sensitive reason. Avoid per-event or unbounded revision labels on operational metrics.
5. Revert through a new reviewed revision. Test a cold restart after rejection. Memory alone cannot preserve the last working settings after process death.

[ConfigMap projections](https://kubernetes.io/docs/concepts/configuration/configmap/) reach pods at different times. They cannot coordinate a fleet-wide cutover. Also, today's `-action probe` parses the file before checking gRPC. An invalid candidate file could fail the probe while the old process is healthy. Keep the probe tied to the active endpoint and isolate candidate validation.

## Try a release and decide whether to keep it

Record the application digest and SDK, sidecar digest, configuration revision, catalog, versioned Secret references, expected cluster and topic identities, groups and rollback target. Keep the previous artifacts available through the observation window. Check that credentials remain usable and the old version is still permitted by security policy.

```mermaid
flowchart TD
    A["A serves while B is checked"] --> B{"Compatible and isolated checks pass?"}
    B -->|No| C["Reject B and keep A"]
    B -->|Yes| D["Admit a limited live candidate"]
    D --> E{"Delivery evidence"}
    E -->|Healthy| F["Expand in stages and verify again"]
    E -->|Inconclusive| G["Pause and investigate"]
    E -->|Failure specific to B| H{"Can A handle current data?"}
    H -->|Yes| I["Drain B and restore compatible A"]
    H -->|No| J["Stop affected work and reconcile"]
    I --> K["Verify application recovery and offsets"]
```

**Prepare.** Run `-action check` on the candidate image. Use the [preflight Job](../../deployment/confluent/README.md#preflight-rollout-and-rollback) with its exact configuration and Secret references in an approved test environment. It checks registry pins, broker connectivity, authentication and topic visibility. Read, write and group authorization need separate evidence. Stage the candidate ConfigMap before any Job that depends on it. An Argo CD [PreSync hook](https://argo-cd.readthedocs.io/en/stable/user-guide/sync-waves/) runs before ordinary manifests in the same sync.

**Try in isolation.** Verify compatible SDK opens and a synthetic round trip with an independent observer and a side-effect-free sink. Keep preview consumers out of the live group. Opening with zero credit avoids joining, but cannot demonstrate consumer progress. A second group connected to real handlers can repeat business effects.

**Limit live exposure.** Keep the group stable for compatible worker upgrades. [Kafka assigns partitions](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html) as members join. One candidate might own the busiest partition or none. An HTTP traffic percentage cannot bound that exposure. A pod can join Kafka before Kubernetes readiness succeeds. Gate participation explicitly when isolation matters. With a single replica, allow for a processing pause even with surge capacity.

**Observe.** Compare the candidate and stable workers using [delivery metrics](../../deployment/observability/README.md#interpret-the-data), application subscription state, caller-observed receipts, committed progress per partition, backlog age, resource use and restarts. Require evidence of work when backlog exists. An idle partition or missing telemetry alone proves little. Pause on shared broker outages, inconclusive samples or missing monitoring. Do not restart the fleet on a dependency failure.

**Promote or recover.** Start with an isolated pilot, then one low-risk workload, then progressively larger compatible groups of applications. Keep incompatible versions on a separate upgrade path. Limit automatic recovery to an approved compatible target, verify it and stop repeated attempts if recovery fails. Retire old credentials only after the final old client exits and the fallback no longer needs them.

The [worker template](../../deployment/confluent/worker.yaml) requests one surge pod and zero unavailable pods. Its probe only checks local gRPC health. A Deployment progress deadline reports a stall and leaves recovery to the platform. With [Argo CD automated sync](https://argo-cd.readthedocs.io/en/stable/user-guide/auto_sync/), correct the desired release in Git. If the platform already uses [Argo Rollouts analysis](https://argo-rollouts.readthedocs.io/en/stable/features/analysis/), it can evaluate the candidate and abort or pause. Its [rollback leaves Git unchanged](https://argo-rollouts.readthedocs.io/en/stable/FAQ/). Neither mechanism belongs in the Go engine.

## Hand over work safely

**Consumers.** Stop new dispatch, return unstarted deliveries where negotiated, and let running handlers finish within the shutdown budget. Keep publishing available for those handlers. Commit only the resolved prefix while ownership remains valid. On loss, invalidate tokens and reopen from committed progress with a fresh session. A drain acknowledgement alone proves no durable commit. Application effects may repeat. Zero credit during a page does not extend its deadline.

**Publishers.** Stop new external submissions at a defined boundary. Once finishing handlers no longer need to publish, settle admitted batches and deliver receipts before closing the producer. Bound waiting and memory. Expose backpressure or failure when the budget expires. Reconcile uncertain submissions using stable identities. [Producer idempotence](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/producer/KafkaProducer.html) cannot deduplicate arbitrary application resubmissions.

Today the [protocol](../../proto/sidecar/v1/events.proto) lets the server request a subscriber drain. Publish drain starts at the client. In a sidecar-only shutdown, [the engine](../../engine/publish.go) can already be refusing new batches while handlers finish. A future server-initiated publisher drain would need negotiation, older-peer behavior, bounded waiting for idle streams and tests for requests crossing the last batch. [Graceful gRPC shutdown](https://grpc.io/docs/guides/server-graceful-stop/) alone cannot settle the business outcome of a lost receipt.

**Application recovery.** The [Kotlin SDK](../../sdk/kotlin/src/main/kotlin/pillion/Messaging.kt) can reopen after a clean peer drain or recoverable transport loss. A catalog mismatch, authorization failure or exhausted event can terminate the subscription. Replacing the binary alone cannot restart a failed application job. Verify all required jobs and explicitly restart a failed subscription or restore a compatible worker after repair. Never turn every terminal failure into an automatic retry.

## When rollback becomes a migration

Restoring a previous image cannot retract a Kafka record, reverse a handler's effect or restore a revoked credential. Recheck compatibility after the candidate has handled traffic.

| Situation | Response |
| --- | --- |
| Candidate fails before live work | Reject it. Keep the serving release and report the reason. |
| Candidate regresses on the same data and the fallback remains compatible | Drain it, restore the approved release and verify progress without resetting offsets. |
| A new writer has produced retained records | Keep every required writer definition with a compatible reader. Stop and repair if the old reader loses business meaning. |
| A destination has changed and a write is uncertain | Stop that route. Reconcile both destinations before deciding where to resume. |
| Cluster, source identity or group history changed | Follow a specific migration plan with explicit starting positions and a separate return path. |

### Broker address, topic and cluster changes

**Same cluster.** The [bootstrap address](https://kafka.apache.org/41/configuration/producer-configs/) lets a client discover brokers. Kafka chooses each partition's leader. Pillion already [recovers from leader changes](../evidence/leader-change.md). For a seed change, verify the expected [cluster ID](https://kafka.apache.org/41/design/protocol/) through an independent authenticated connection. Evaluate [franz-go UpdateSeedBrokers](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kgo#Client.UpdateSeedBrokers) for seed maintenance. Replacing seeds alone does not redirect established traffic to another cluster.

**New topic.** For an ordered route, prepare downstream readers and verify physical topic identity, permissions, schema pins, partitioning and keys. Pause every producer for that logical route, including other replicas. Drain outstanding writes and reconcile unknowns. Record the final positions on the old topic and verify downstream progress through that boundary. Switch all affected writers, verify the new route and then resume. Retain the old topic for recovery. If a writer cannot be stopped or a previous write remains unresolved, hold the transition. Avoid automatic dual writes. For a subscription change, review the new group's position on each target partition and keep any [lag scaler](SCALING.md) aligned.

**New cluster.** Coordinate replicated history, group checkpoints, registry IDs, ACLs, key placement and a tested return path outside Pillion. The same group name cannot transfer offsets between clusters. A copied topic can also change the [derived identities of events without Pillion headers](../evidence/foreign-events.md). Evaluate [Cluster Linking](https://docs.confluent.io/cloud/current/multi-cloud/cluster-linking/migrate-cc.html) and [Schema Linking](https://docs.confluent.io/cloud/current/sr/schema-linking.html) where available. Stop source writers and verify replication and offset synchronization before promotion. Plan how to reconcile writes made after promotion before considering a return.

## Suggested order of work

1. Prove application readiness, release compatibility and recovery with [two real releases](../evidence/sidecar-upgrades.md). Add a read-only change report before automating decisions.
2. Qualify rolling replacement, credential rotation and bounded rollback through the platform's deployment workflow.
3. Prototype live tuning for one independent setting. Include rejected revisions and cold starts.
4. Compare sidecar-only recovery with whole-pod replacement. Pursue it if avoiding application restarts materially helps the pilot.
5. Treat routing and cluster migrations as separate exercises. Revisit dual sidecars only if measured interruptions justify changing the architecture.
