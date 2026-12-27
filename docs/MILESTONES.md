# Delivery milestones

[Agent handoff](../AGENTS.md) · [Architecture](ARCHITECTURE.md) · [Protocol](PROTOCOL.md) · [Operations](OPERATIONS.md) · [Verification](VERIFICATION.md)

**Current state** — M2 contract work in progress. See [M2 evidence and remaining gates](evidence/M2-local.md). M1 qualification remains open. [Local harness](../bench/README.md) written. [Offline results and next test](evidence/M1-local.md). Full-path comparison complete. Use franz-go for the prototype. Keep 64-record frames as the provisional baseline. The 100k/s target is unqualified. The [Docker scaling and crash checks](evidence/M1-local.md#consumer-group-scaling-and-crash-recovery-b03fe34) passed. Next establish the pilot workload and latency budget. Live KEDA scale-out and scale-in remain staging work.

Mark a milestone complete only when its exit evidence is linked here. Dates and production throughput remain open. Use the gates below to decide whether to proceed.

## [x] M0 — Capture the design

- [x] Record requirements, prototype hazards, platform boundaries and deferred work.
- [x] Define proposed contracts, performance comparisons, failure cases and rollout strategy.

Evidence is the linked design set above. The historical baseline is `5901687`.

## M1 — Measure before committing to a client

- [x] Create `bench/` with deterministic small Avro fixtures, a reproducible local broker setup, native Kotlin baseline and independent gRPC loopback load generator.
- [x] Compare both Go producers directly and via gRPC with a common verification reader. [Burst results](evidence/M1-local.md).
- [x] Verify paced publication with concurrent Kotlin reading. [Counters](evidence/M1-paced.txt).
- [x] Compare both Go readers with the native path and record combined container costs. [Results and provisional choice](evidence/M1-local.md).
- [x] Measure Go process costs and schedule-to-admission delay. Check 256-record frames against both 64-record controls. [Diagnostic evidence](evidence/M1-local.md).
- [x] Measure 1, 2, 4 and 6 real consumer group members at the same aggregate rate. Verify partition distribution, ordered delivery and committed offsets. Inject a crash after processing and check recovery, duplicates and missing IDs. [Runner](../bench/README.md#consumer-group-scaling).
- [ ] Validate revised sender timings and collect remaining representative cases from the [experiment matrix](VERIFICATION.md) on a suitable host.
- [ ] Collect representative workload limits from a pilot team. Record a client decision, tradeoffs and provisional batching and resource budgets.

**Exit** — Reproducible results and a written decision under `docs/evidence/`. Separate local and cloud evidence. If the additional hop is too costly, report the bottleneck and revisit transport or deployment before M2.

## M2 — Freeze a testable v1 contract

- [x] Write [v1 Protobuf](../proto/sidecar/v1/events.proto), add a compatibility baseline and a [language-neutral exchange](../contract/README.md).
- [x] Generate Go and Kotlin bindings and verify the [compatibility and interoperability suite](evidence/M2-local.md) in Docker.
- [x] Specify opening, credits, acknowledgements, unknown outcomes, disconnect, drain, size limits and mixed-version behaviour.
- [ ] Determine actual Avro key and value conventions, subject strategy, framing and schema discovery with representative synthetic JVM fixtures.

**Exit** — Interoperable client/server tests cover the [protocol](PROTOCOL.md), including malformed frames, partial batches and schema evolution. No public offsets, credentials or polling API.

## M3 — Implement the Go delivery engine

- [ ] Add typed configuration, loopback server, shared producer and isolated subscription consumers.
- [ ] Implement bounded queues, credit accounting, safe offset tracking, ownership changes, graceful drain and cancellation.
- [ ] Support `partition` and `none` ordering and independent subscriptions in one pod.

**Exit** — Real Kafka tests and randomized state tests demonstrate no commit over unresolved work, no lost poll tails and bounded memory under overload. Run Go race detection.

## M4 — Deliver a framework-independent Kotlin SDK

- [ ] Add coroutine publishing, streaming receipts, typed subscriptions, batch handling, cancellation and reconnect.
- [ ] Include Avro codec integration, identity and duplicate-handling examples, a plain Kotlin sample and a second-language interoperability test.
- [ ] Prepare versioned Maven packaging and a local quick start with reproducible commands.

**Exit** — A developer can publish, consume, handle failures and restart without a Kafka client in the application, explicit commits, Spring or registry credentials.

## M5 — Qualify Confluent Cloud integration

- [ ] Use existing Kafka and registry identities, verified TLS, mounted configuration and restricted secrets. Verify rotation and authorization failures.
- [ ] Validate caching, schema references, reader/writer evolution and both directions of compatibility against existing JVM conventions.
- [ ] Repeat the agreed performance subset on approved non-production infrastructure and account for replica surge and cluster quotas.

**Exit** — Document tested environment, capacity, compatibility and limitations. Cloud qualification remains open if only local evidence exists.

## M6 — Exercise failure recovery

- [ ] Implement bounded retries, outage detection, ordered blocking, durable quarantine and authorized replay procedure.
- [ ] Execute the [failure matrix](VERIFICATION.md) with independent event reconciliation, multi-broker failures, process kills, rebalances, sustained load and restart.
- [ ] Establish retention alerts and document handling of unknown publishes and duplicate business effects.

**Exit** — No unexplained loss or unsafe progress. Demonstrate successful recovery, bounded memory, replay and measurable duplicate rates. Resolve any failed safety case before piloting.

## M7 — Prepare platform rollout

- [ ] Validate the [KEDA worker example](../deployment/kubernetes/keda/worker.example.yaml) with actual CRDs in staging. Test lag-triggered scaling, stabilization, scaler failure, skew and replica ownership across Argo CD sync. Record a fixed-count rollback procedure.

- [ ] Provide standalone Argo CD-compatible manifests, probes, resource budgets, dashboards, traces, alerts and operational runbooks.
- [ ] Test deployment ordering, credential rotation, upgrades, graceful and forced shutdown and rollback.
- [ ] Track shared Helm/application template integration separately for later. Do not take ownership of topics or ACL provisioning.

**Exit** — A test deployment and rollback preserve subscription progress. Operators can diagnose stalled delivery and recover without direct credentials in applications.

## M8 — Pilot and release decision

- [ ] Pilot a representative high-rate service and an ordered workload. Include multiple subscriptions and a non-Spring application where available.
- [ ] Agree SLOs, resource ceilings, duplicate handling, escalation ownership, SDK compatibility window and upgrade policy.
- [ ] Compare measured results with the native baseline, rehearse rollback and gather onboarding feedback.

**Exit** — Record a go/no-go decision with measured limits, outstanding risks, recovery evidence and named support owners before wider adoption.

## Open decisions and deferrals

| When | Information needed |
| --- | --- |
| M1 | Peak and burst rates, serialized sizes, handler times, hot keys, partitions, latency budget and CPU/memory headroom |
| M2 | Existing Avro subjects, key codecs, registry features, event identity and compatibility requirements |
| M5 | Auth mechanism, cluster tier and quotas, representative staging access and rotation process |
| M6–M8 | Which handlers persist data, duplicate tolerance, replay rights, ordering boundaries, retention and team ownership |

Defer per-key scheduling, Spring Boot starter, additional SDKs, shared chart integration, dedicated replay UI and outbox tooling until justified. No universal exactly-once guarantee, local durable spool, runtime topic administration or general-purpose streaming framework.

For each update record the date, commit, commands, evidence link, remaining risks and next task. Keep this file's current-state paragraph accurate.
