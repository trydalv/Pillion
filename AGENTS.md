# Kafka Sidecar agent handoff

This project standardizes Kafka access for application teams with limited Kafka experience. The platform team owns the sidecar. The design on this branch supersedes the Kotlin server prototype at `5901687335442bdf34975e51112611681d235107`.

## Resume work

1. Check `git status --short --branch` and `git log -1 --oneline`. Preserve unrelated changes. M2 started on `feature/m2-streaming-contract` from merged main `1f2a3ba`.
2. Read [milestones](docs/MILESTONES.md) for the first incomplete item, [architecture](docs/ARCHITECTURE.md) for invariants and [protocol](docs/PROTOCOL.md) for the proposed API. [Operations](docs/OPERATIONS.md) and [verification](docs/VERIFICATION.md) define rollout and evidence requirements.
3. Resume M2 from [contract evidence](docs/evidence/M2-local.md) and the [interop guide](contract/README.md). Keep M1 performance qualification separate. See [local evidence](docs/evidence/M1-local.md) and the [benchmark guide](bench/README.md). The revised architecture scales application and sidecar together. Read [scaling](docs/SCALING.md). The local Docker group benchmark passed including worker loss. See the M1 evidence for the unresolved latency and capacity questions. Use franz-go for prototyping. KEDA is an optional platform integration. Never apply the placeholder manifest to a live cluster. Do not claim cloud performance from local measurements.
4. At each handoff update the milestone checklist, record actual commands, results, decisions and unresolved risks, then name the next task. Update the relevant contract if a measured decision changes it. Do not check off a gate without evidence.

## Project boundaries

- Go server, bidirectional gRPC, Avro events, Kotlin-first SDK with no required framework. No HTTP messaging API or application-controlled commits. Keep the wire contract usable from other languages.
- Topic and ACL provisioning already exists. Do not add a controller, grant permissions or auto-create production resources. Use synthetic data and local test credentials. Never commit credentials, customer records or payload dumps.
- Keep experiments separate from the historical Gradle modules. Suggested paths are `bench/`, `proto/sidecar/v1/`, `cmd/sidecar/`, `internal/` and `sdk/kotlin/`. The M2 probe is isolated under `contract/`.
- The prototype may be replaced. Before removing it, check for any dependencies and retain regression cases from the architecture document. Gradle can remain useful for the Kotlin SDK and benchmarks.
- Old client examples, deployment YAML, summaries and historical instructions describe the prototype only. Do not copy its performance numbers, consumer model or security assumptions.
- A Spring adapter and shared Helm/application template integration are follow-ups. Neither is a prerequisite for the core SDK or local benchmark.

## Decision status

The organization supplied the environment and workload characteristics. Specific RPC names, config keys, defaults, thresholds and package layout are proposals until tested. Do not invent a production traffic target, assume that all consumers write databases or promise exactly-once business effects.
