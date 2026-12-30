# Pillion agent handoff

This project standardizes Kafka access for application teams with limited Kafka experience. The platform team owns the sidecar. The design on this branch supersedes the Kotlin server prototype at `5901687335442bdf34975e51112611681d235107`.

## Resume work

1. Check `git status --short --branch` and `git log -1 --oneline`. Preserve unrelated changes. Work in the project checkout. M3 started on `feature/m3-delivery-engin` from `dbcc9b1`. Keep branch creation, development and pushes in this same checkout.
2. Read the [engineering review](docs/project/REVIEW.md), [revised work order](docs/project/MILESTONES.md) and [single-worker restart evidence](docs/evidence/lifecycle.md) before following the numbered milestones. Review [transaction, catalog and ordering results](docs/evidence/transactions.md) and [JVM compatibility and rollback](docs/evidence/compatibility.md). Read the [worker benchmark evidence](docs/evidence/worker-benchmark.md) and [ordered recovery investigation](docs/evidence/ordered-recovery.md). The [idle-broker stall is fixed](docs/evidence/ordered-recovery.md#fix-applied-to-the-engine) with one fetch per broker. [Consuming](docs/evidence/pod-limits.md) and [publishing](docs/evidence/publish-limits.md) at the pod limits are measured. The consumer [survives a broker failure](docs/evidence/coordinator-loss.md). The first alpha is published and its [build and release checks](docs/evidence/tool-review.md) are done. Keep the [load matrix](docs/project/VERIFICATION.md#sdk-and-engine-benchmark) open. Preserve the remaining multi-worker, readiness and organization-specific compatibility checks. Read [architecture](docs/design/ARCHITECTURE.md) for invariants and [protocol](docs/design/PROTOCOL.md) for the proposed API. [Operations](docs/operations/OPERATIONS.md) and [verification](docs/project/VERIFICATION.md) define rollout and evidence requirements.
3. The user will wire M5 in their work environment later. Read the [wiring guide](deployment/confluent/README.md) and [open gates](docs/evidence/M5-local.md). Review [M7 rollout evidence](docs/evidence/M7-local.md) and [M6 recovery results](docs/evidence/M6-local.md) using the [recovery runbook](docs/operations/RECOVERY.md). Keep live replay separate from the runtime sidecar. Review [M4 results](docs/evidence/M4-local.md) and the [SDK guide](sdk/README.md). The sample uses local plaintext Kafka and synthetic registry IDs. Review the [local engine evidence](docs/evidence/M3-local.md) and the [engine guide](engine/README.md). Review remaining M2 gates in [contract evidence](docs/evidence/M2-local.md) and the [interop guide](contract/README.md). Keep M1 performance qualification separate. See [local evidence](docs/evidence/M1-local.md) and the [benchmark guide](bench/README.md). The revised architecture scales application and sidecar together. Read [scaling](docs/design/SCALING.md). The local Docker group benchmark passed including worker loss. See the M1 evidence for the unresolved latency and capacity questions. Use franz-go for prototyping. KEDA is an optional platform integration. Never apply the placeholder manifest to a live cluster. Do not claim cloud performance from local measurements.
4. At each handoff update the milestone checklist, record actual commands, results, decisions and unresolved risks, then name the next task. Update the relevant contract if a measured decision changes it. Do not check off a gate without evidence.

## Dependency decisions

Follow the [dependency policy](docs/project/DEPENDENCIES.md) before adding imports, changing dependencies or introducing build tools. Reuse approved components within their listed scope without a separate request. Check the exact coordinate and purpose, including when a package already appears transitively. A publisher name alone grants no approval.

For a new dependency or expanded scope, include the policy's review record with the change. Keep unverified packages out of the build. Flag gaps for a maintainer and never approve your own addition or exception. Keep test helpers out of release artifacts.

Run the [automated checks](docs/project/DEPENDENCIES.md#automated-checks) for dependency changes. Inspect inventory diffs and recheck the packaged SDK after a fresh export. Never regenerate a baseline just to silence a check.

## Project boundaries

- The product is **Pillion**, a sidecar for Apache Kafka. Do not put Kafka in the product name. Keep the technical `sidecar` names in message headers, the gRPC contract and metrics. The repository and Go module paths keep their old name until the maintainer renames the repository.
- Follow the [direction](docs/design/ARCHITECTURE.md#direction): Kafka only, one sidecar per pod and thin SDKs. Check proposed features against its rules for additions. Support for other brokers is out of scope.
- Go server, bidirectional gRPC, Avro events, Kotlin-first SDK with no required framework. No HTTP messaging API or application-controlled commits. Keep the wire contract usable from other languages.
- Topic and ACL provisioning already exists. Do not add a controller, grant permissions or auto-create production resources. Use synthetic data and local test credentials. Never commit credentials, customer records or payload dumps.
- Keep experiments in `bench/`. The M2 probe is isolated under `contract/`.
- The first Kotlin prototype was removed and remains in Git history at `5901687`. Do not copy its performance numbers, consumer model or security assumptions. Its [known faults](docs/design/ARCHITECTURE.md#regressions-from-the-historical-prototype) stay as regression cases.
- Keep Markdown under `docs/`, except for README files beside the code they describe. Use `design/`, `operations/`, `project/` and `evidence/`, with raw results in `evidence/data/`. List new pages in the [index](docs/README.md).
- A Spring adapter and shared Helm/application template integration are follow-ups. Neither is a prerequisite for the core SDK or local benchmark.

## Decision status

The organization supplied the environment and workload characteristics. Specific RPC names, config keys, defaults, thresholds and package layout are proposals until tested. Do not invent a production traffic target, assume that all consumers write databases or promise exactly-once business effects.
