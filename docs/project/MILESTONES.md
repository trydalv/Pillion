# Delivery milestones

[Agent handoff](../../AGENTS.md) · [Architecture](../design/ARCHITECTURE.md) · [Protocol](../design/PROTOCOL.md) · [Operations](../operations/OPERATIONS.md) · [Verification](VERIFICATION.md)

**Current state, 31 December 2026** — Local delivery and recovery checks passed in the project working tree. M3 and M4 check marks refer to their original local scope. M1 capacity, M2 interoperability with existing applications, M5 cloud qualification, M6 sustained recovery and M7 rollout remain open. Read the [engineering review](REVIEW.md) before starting new work. The original milestone numbers group the evidence. Use the sequence below for execution.

## Revised work order

| Order | Lead and environment | Deliverable and decision |
| --- | --- | --- |
| 1 | SDK and engine, local | [Single-worker lifecycle verified](../evidence/lifecycle.md). Repeat with a second worker and real readiness and alert wiring before the pilot. |
| 2 | Platform and pilot team, local fixtures then work | [Input compatibility](VERIFICATION.md#input-compatibility). Decide transaction isolation and identity, verify a versioned catalog and mixed releases. Obtain the pilot workload and approved synthetic JVM fixtures in parallel. Keep v1 provisional. |
| 3 | Performance and operations, local | [SDK and engine benchmark](VERIFICATION.md#sdk-and-engine-benchmark). Measure the current path against native Kotlin. Check blocked partitions, partial receipts, process memory and alert behavior. Use the results to decide whether to pipeline or change scheduling. |
| 4 | Platform, clean checkout and staging | Reproduce the candidate in CI. Validate fixed replicas, permissions, rotation, recovery and rollback with the same artifacts. Repeat load and fault tests under agreed limits. |
| 5 | Platform and service owner, staging | Test KEDA against the fixed baseline only where lag scaling is useful. Complete the soak, agree on-call responsibilities and record the M8 decision for each workload. |

**Next local task** — Work through the list [before the pilot](#before-the-pilot). The consumer now [survives a broker failure](../evidence/coordinator-loss.md). Keep [M5 wiring](../../deployment/confluent/README.md), live authorization and Argo CD in the work environment. Defer the shared application template. No changes to topic or ACL ownership.

## Decisions on 31 December 2026

- **A failing handler stops the subscription.** This happens after three attempts, for any exception, and also when many events fail at once. Crashing early gives direct feedback. A subscription can instead be set to wait and try again. Every attempt shows in logs and metrics.
- **Pillion reads topics that other applications write.** An event without the `sidecar.` headers gets an ID from its position in Kafka. This covers Avro with Schema Registry.
- **Pillion never creates topics.** Whoever runs Kafka creates them. A missing topic gives a clear error.
- **Adding partitions works as in Kafka.** `stop` ends the consumer, like Kafka's `none`. `earliest` reads a new partition from the start. There is no special rule on top.
- **Metrics and traces can leave the pod.** Dashboards and alerts belong in the organization's own systems. Messaging stays inside the pod.
- **An easy start comes before more speed.** A team should be able to begin without asking the authors.

### Before the pilot

In this order:

- [x] Use one rule for handler failures, with the option to wait and visible attempts. [Results](../evidence/handler-failures.md)
- [x] Give clear errors for missing topics and wrong settings, and log why a subscription ended. [Results](../evidence/clear-errors.md)
- [x] Let an application call `publish` from more than four places at once. [Results](../evidence/many-publishers.md)
- [x] Correct the two log alerts, and keep an alert active until its cause is gone. Test that each one fires. [Results](../evidence/alerts.md)
- [x] Read Avro topics that other applications write. [Results](../evidence/foreign-events.md)
- [x] Allow metrics and traces to be collected from outside the pod. [Results](../evidence/metrics-outside.md)
- [x] Explain in the guide what [happens when partitions are added](../operations/OPERATIONS.md#adding-partitions).
- [x] Run two sidecars overnight with order per key, while brokers, sidecars and applications are stopped now and then. [Results](../evidence/overnight.md)
- [x] Test handlers on several threads, and measure the delay with evenly spread events. [Results](../evidence/even-traffic.md)
- [x] Remove the finished fetch experiments from the engine.

## Planned work environment checks, from January 2027

The maintainer will run these on a work computer and then in a proper work environment. [Testing Pillion at work](../operations/WORK-TESTS.md) lists every test and when it passes. Follow the organization's rules for data and credentials. Bring back only synthetic or approved results.

- [ ] **Work computer** — Pull `main` and run `.\engine\test.ps1`, `.\engine\recovery.ps1` and `.\sdk\test.ps1`. This confirms the scripts on Windows with Docker Desktop.
- [ ] **Work computer** — Run `.\bench\perf\load.ps1 -Runs 3` on an otherwise idle machine. Compare memory and broker failure pauses with the cloud sandbox results.
- [ ] **Work environment** — Run the [preflight job](../../deployment/confluent/README.md#preflight-rollout-and-rollback) against non-production Confluent Cloud. Check sign-in, schema lookup, topic access and group permissions.
- [ ] **Work environment** — Check a real topic's Avro format, compression ratio, record sizes and schema versions.
- [ ] **Work environment** — Deploy one replica with approved test data. Measure memory, latency and restart behavior, then rehearse rollback.

## Follow-up acceptance checks

- [x] **M3/M4** — Verify sidecar-only restarts, competing opens, application drain and visible decoder failures with the [packaged SDK](../evidence/lifecycle.md). Expose stream state independently of listener health.
- [ ] **M3/M4/M7** — Repeat during multi-worker handoff. Check an idle unassigned member, ordered blockage, application readiness and operator alerts. Repeat the simulated mid-page pause and teardown checks against real brokers.
- [x] **M2/M3** — Reproduce premature delivery in the simulator and verify [committed reads on Kafka](../evidence/transactions.md#docker-kafka-result) across both abort and commit.
- [x] **M2/M3** — Check [16 synthetic input cases](../evidence/transactions.md#retained-input) and demonstrate that an unknown writer blocks a later valid record across two opens in the simulator and on Kafka.
- [x] **M2/M4** — Reject [mismatched schemas and ordering](../evidence/transactions.md#schema-and-ordering-checks) before business handling. Recheck required ordering on reconnect.
- [x] **M2/M4** — Verify [JVM interoperability](../evidence/compatibility.md) on disposable Kafka, including transactions, key placement, retained writers and reader rollback.
- [ ] **M2/M5** — Repeat with the organization's serializer, partitioner and existing topic profile. Rehearse mixed application and sidecar image releases and rollback.
- [x] **M1/M3/M4** — Both clients passed all three phases and [16 offset audits](../evidence/worker-benchmark.md) on one partition with unordered handlers.
- [x] **M1/M3/M4** — Check [worker concurrency, delays and ordering](../evidence/worker-benchmark.md) and reproduce the [ordered recovery frame count](../evidence/ordered-recovery.md) with direct poll measurements.
- [x] **M1/M3/M4** — Repeat the [comparison with the native client](../evidence/benchmark-comparison.md) using the updated Kafka client, including handlers that do work.
- [x] **M1/M3** — Simulate [catch-up under live traffic on three brokers](../evidence/ordered-recovery.md#live-catch-up-across-three-brokers) with balanced, idle-broker and hot-partition input.
- [x] **M3** — Confirm the single-slot stall on [real Kafka](../evidence/ordered-recovery.md#fetch-policies-on-three-kafka-brokers) and compare fetch policies with peak memory.
- [x] **M3** — [Allow one fetch per broker](../evidence/ordered-recovery.md#fix-applied-to-the-engine), remove the poll byte rejection it exposed and repeat the engine, recovery and SDK suites.
- [x] **M1/M3** — Measure the fix with the Kotlin worker on several brokers, compressible payloads and the pod memory limit. [Lower the fetch size and session timeout](../evidence/pod-limits.md).
- [x] **M1/M3** — Repeat for publishing, alone and during a broker failure. [Keep batches within the broker limit](../evidence/publish-limits.md).
- [x] **M1/M3** — [Keep the consumer through a coordinator failure](../evidence/coordinator-loss.md).
- [x] **M1/M3** — [Mix partitions while catching up](../evidence/ordered-catch-up.md) in strict order.
- [x] **M1/M3/M4** — [Send more events per delivery](../evidence/larger-deliveries.md) and return the ones that have not started on shutdown.
- [x] **M1/M3/M4** — Add [order per key](../evidence/order-per-key.md) as a third ordering setting.
- [ ] **M1/M3/M4** — Publish a capacity curve for the current SDK and engine. Capture slow-handler effects on frame completion, page deadlines and unrelated partitions before changing defaults.
- [ ] **M6/M7** — Run failure injection during concurrent publishing and consumption. Verify group progress, per-partition lag, outage behavior across multiple workers, trace collector loss and alert firing and recovery.
- [ ] **M2/M7** — Compare generated Go bindings with the checked-in bindings. Run [hosted checks](../../.github/workflows/sidecar.yaml) from the candidate revision and record image, SDK, catalog and rollback versions together.

Mark a milestone complete only when its exit evidence is linked here. Dates and production throughput remain open. Use the gates below to decide whether to proceed.

## [x] M0 — Capture the design

- [x] Record requirements, prototype hazards, platform boundaries and deferred work.
- [x] Define proposed contracts, performance comparisons, failure cases and rollout strategy.

Evidence is the linked design set above. The historical baseline is `5901687`.

## M1 — Measure before committing to a client

- [x] Create `bench/` with deterministic small Avro fixtures, a reproducible local broker setup, native Kotlin baseline and independent gRPC loopback load generator.
- [x] Compare both Go producers directly and via gRPC with a common verification reader. [Burst results](../evidence/M1-local.md).
- [x] Verify paced publication with concurrent Kotlin reading. [Counters](../evidence/data/M1-paced.txt).
- [x] Compare both Go readers with the native path and record combined container costs. [Results and provisional choice](../evidence/M1-local.md).
- [x] Measure Go process costs and schedule-to-admission delay. Check 256-record frames against both 64-record controls. [Diagnostic evidence](../evidence/M1-local.md).
- [x] Measure 1, 2, 4 and 6 real consumer group members at the same aggregate rate. Verify partition distribution, ordered delivery and committed offsets. Inject a crash after processing and check recovery, duplicates and missing IDs. [Runner](../../bench/README.md#consumer-group-scaling).
- [ ] Validate revised sender timings and collect remaining representative cases from the [experiment matrix](VERIFICATION.md) on a suitable host.
- [ ] Collect representative workload limits from a pilot team. Record a client decision, tradeoffs and provisional batching and resource budgets.

**Exit** — Reproducible results and a written decision under `docs/evidence/`. Separate local and cloud evidence. If the additional hop is too costly, isolate the bottleneck before freezing v1 or recommending adoption.

## M2 — Freeze a testable v1 contract

- [x] Write [v1 Protobuf](../../proto/sidecar/v1/events.proto), add a compatibility baseline and a [language-neutral exchange](../../contract/README.md).
- [x] Generate Go and Kotlin bindings and verify the [compatibility and interoperability suite](../evidence/M2-local.md) in Docker.
- [x] Specify opening, credits, acknowledgements, unknown outcomes, disconnect, drain, size limits and mixed-version behaviour.
- [ ] Determine actual Avro key and value conventions, subject strategy, framing and schema discovery with representative synthetic JVM fixtures.

**Exit** — Interoperable client/server tests cover the [protocol](../design/PROTOCOL.md), including malformed frames, partial batches and schema evolution. No public offsets, credentials or polling API.

## [x] M3 — Implement the Go delivery engine

- [x] Add typed configuration, loopback server, shared producer and isolated subscription consumers.
- [x] Implement bounded queues, credit accounting, safe offset tracking, consumer replacement, graceful drain and cancellation. See [local M3 tests](../evidence/M3-local.md).
- [x] Exercise ownership handoff and memory pressure with multiple consumers on real Kafka.
- [x] Support `partition`, `key` and `none` ordering and independent subscriptions in one pod.

**Exit** — Real Kafka tests and randomized state tests demonstrate no commit over unresolved work, no lost poll tails and bounded memory under overload. Run Go race detection.

## [x] M4 — Deliver a framework-independent Kotlin SDK

- [x] Add coroutine publishing, streaming receipts, typed subscriptions, batch handling, cancellation and reconnect.
- [x] Include Avro codec integration, identity and duplicate-handling examples, a plain Kotlin sample and a second-language interoperability test.
- [x] Prepare versioned Maven packaging and a local quick start with reproducible commands.

See [local M4 evidence](../evidence/M4-local.md), [sidecar restart results](../evidence/lifecycle.md) and the [Kotlin quick start](../../sdk/README.md).

**Exit** — A developer can publish, consume, handle failures and restart without a Kafka client in the application, explicit commits, Spring or registry credentials.

## M5 — Qualify Confluent Cloud integration

- [x] Add the Confluent Cloud transport, pinned registry catalog, Kustomize worker and optional preflight Job. Verify the [local template](../evidence/M5-local.md).
- [ ] Use existing Kafka and registry identities, verified TLS, mounted configuration and restricted secrets. Verify rotation and authorization failures.
- [ ] Validate caching, schema references, reader/writer evolution and both directions of compatibility against existing JVM conventions.
- [ ] Repeat the agreed performance subset on approved non-production infrastructure and account for replica surge and cluster quotas.

**Exit** — Document tested environment, capacity, compatibility and limitations. Cloud qualification remains open if only local evidence exists.

## M6 — Exercise failure recovery

- [x] Implement bounded retries, outage detection, ordered blocking, broker-confirmed quarantine and the authorized replay procedure. See [simulation evidence](../evidence/M6-local.md).
- [x] Run the [three-broker recovery exercise](../evidence/M6-local.md) with leader loss, process kills, quarantine duplicates and replay.
- [ ] Execute the [failure matrix](VERIFICATION.md) with independent event reconciliation, multi-broker failures, process kills, rebalances, sustained load and restart.
- [x] Add [retention and outage rule templates](../../deployment/observability/recovery.loki.yaml) and a [runbook](../operations/RECOVERY.md) for replay, unknown publishes and duplicate effects.
- [ ] Connect alert routing to the work environment and verify operator notifications.

**Exit** — No unexplained loss or unsafe progress. Demonstrate successful recovery, bounded memory, replay and measurable duplicate rates. Resolve any failed safety case before piloting.

## M7 — Prepare platform rollout

- [x] Render the fixed and scaled examples offline and test loopback metrics, trace export, graceful drain and forced stop. See [M7 evidence](../evidence/M7-local.md).
- [ ] Validate the [KEDA worker overlay](../../deployment/scaled/README.md) with actual CRDs in staging. Test lag-triggered scaling, stabilization, scaler failure, skew and replica ownership across Argo CD sync. Rehearse the documented fixed-count rollback.
- [x] Prepare standalone [worker and probe templates](../../deployment/confluent/README.md), [monitoring assets](../../deployment/observability/README.md) and [fixed-count rollback instructions](../../deployment/scaled/README.md).
- [ ] Validate application and sidecar resource budgets, dashboard labels, traces, alert evaluation, notification routing and operator response with a running workload.
- [ ] Test deployment ordering, credential rotation, upgrades, graceful and forced shutdown and rollback.
- [x] Track [shared Helm/application template integration](../operations/OPERATIONS.md) separately for later. Do not take ownership of topics or ACL provisioning.

**Exit** — A test deployment and rollback preserve subscription progress. Operators can diagnose stalled delivery and recover without direct credentials in applications.

## M8 — Pilot and release decision

- [ ] Pilot a representative high-rate service and an ordered workload. Include multiple subscriptions and a non-Spring application where available.
- [ ] Agree SLOs, resource ceilings, duplicate handling, escalation ownership, SDK compatibility window and upgrade policy.
- [ ] Compare measured results with the native baseline and rehearse rollback.
- [ ] Run the [developer onboarding exercise](REVIEW.md#5-make-the-pilot-test-developer-effort) with a team unfamiliar with Kafka. Record time to first confirmed event, support requests, duplicate handling and response to a missing receipt.

**Exit** — Record a go/no-go decision with measured limits, outstanding risks, recovery evidence and named support owners before wider adoption.

## Dependency governance

The [dependency policy](DEPENDENCIES.md) applies across milestones. Reuse within scope follows normal review. The checks below track release preparation in parallel with the current engineering priorities.

- [x] Record the initial Go and Kotlin runtime register, review criteria, exceptions and [PR prompts](../../.github/pull_request_template.md). See the [baseline review](../evidence/dependency-policy.md).
- [x] Add [dependency checks and inventories](../evidence/dependency-checks.md) for Go and the published SDK. Exercise routine updates, direct dependency admission, test-only imports, SDK scope changes and expiry locally.
- [x] Scan the Go engine and contract, update affected dependencies, rerun the scans and build the Linux binary with Go 1.27.5.
- [x] Verify the pinned Go builder in the [three-broker recovery and Kotlin SDK Docker tests](../evidence/dependency-checks.md#docker-verification-after-the-upgrades). Check the fresh Maven export against the SDK inventory.
- [x] Verify the [workflow](../../.github/workflows/sidecar.yaml) on a hosted runner, including the contract and release image builds. Recheck the [benchmark build](../evidence/tool-review.md#verification) separately.
- [x] Review current direct and indirect dependencies, licenses, advisories and build tools for the [release](../evidence/release-review.md) and the [build, test and benchmark tools](../evidence/tool-review.md).
- [x] Verify [reproducible Go and JVM builds](../evidence/reproducible-builds.md), Gradle locks and artifact integrity. The lock files list the SDK's libraries, and the notices in the image list its Go modules.
- [x] Extend [automated scanning](../evidence/vulnerability-scans.md) to the JVM graph and release image.
- [ ] Require the checks and a review before merging to main.

## Open decisions and deferrals

| When | Information needed |
| --- | --- |
| M1 | Peak and burst rates, serialized sizes, handler times, hot keys, partitions, latency budget and CPU/memory headroom |
| M2 | Existing Avro subjects, key codecs, registry features, event identity and compatibility requirements |
| M5 | Auth mechanism, cluster tier and quotas, representative staging access and rotation process |
| M6–M8 | Which handlers persist data, duplicate tolerance, replay rights, ordering boundaries, retention and team ownership |

Defer Spring Boot starter, additional SDKs, shared chart integration, dedicated replay UI and outbox tooling until justified. No universal exactly-once guarantee, local durable spool, runtime topic administration or general-purpose streaming framework.

For each update record the date, commit, commands, evidence link, remaining risks and next task. Keep this file's current-state paragraph accurate.
