# M7 rollout preparation

2026-12-29, project working tree based on `dbcc9b1`. Local validation only. No secrets, live cluster or registry publication required.

## Checks and decisions

| Check | Result |
| --- | --- |
| In `engine/` run `go vet ./...`, `go test -count=2 ./...` and `go test config.go config_template_test.go` | Passed on Windows with Go 1.27.5. Includes a local OTLP gRPC receiver, valid trace link, private field exclusions, 3,000 operations after collector loss, subscriber drain and forced shutdown of an idle publisher. |
| Start a local build with temporary loopback ports and synthetic `local.json` | JSON startup log, GET /metrics returned 200 with zero-valued failure series, POST returned 405 and /events returned 404. Messaging remains gRPC only. |
| In `engine/simulator/` run `go run .` | 3,900 confirmed during the short simulated run, 3,899 processed, one unique quarantine, two copies, one replay, zero missing. |
| `.\engine\recovery.ps1` on Docker Desktop | [Second three-broker run](M6-local.md#repeat-with-m7-changes) exited 0 with race detection, 14,400 records accounted for and the telemetry and shutdown tests passing. TestTelemetry deliberately stops the receiver, so export timeout and incomplete flush warnings are expected in its log. |
| From the repository root run `./deployment/verify.ps1` | `M7_RENDER_OK`. Rendered both Kustomize variants locally and checked the replica fields, group, broker, topic, scaler references and dashboard panel count. No API server or CRD admission check. |
| Prometheus parser v0.305.0 | All eight dashboard PromQL queries and three rule expressions parsed in a temporary Go module. Fixture YAML decoded. Rule evaluation with promtool and live Grafana import remain pending. |
| `actionlint` v1.7.7 on [sidecar.yaml](../../.github/workflows/sidecar.yaml) | Static validation passed. Hosted CI remains unexecuted. The workflow builds the contract, runs Kafka and Kotlin tests, checks templates and rules, and retains short-lived Docker and Maven artifacts. It has no publishing or deployment step. |

A zero-capacity subscription initially delayed graceful shutdown while trying to leave a group without an available broker. Consumer creation now waits for positive record and byte capacity. The regression test requires drain, drained and clean EOF. A publisher that never closes is disconnected at the configured grace deadline. These tests cover local RPC behavior. Rehearse actual Pod termination and progress recovery in staging.

## Next checks

1. Run the [CI workflow](../../.github/workflows/sidecar.yaml) on a reviewed branch. Confirm test fixtures, Maven consumption, image startup and artifact retention.
2. Complete [Confluent preflight and rotation](../../deployment/confluent/README.md) at work. Record supported schemas, quotas and application idempotency. Install a Pod-local collector and verify [dashboard labels, traces and alerts](../../deployment/observability/README.md).
3. Rehearse [KEDA, Argo sync and fixed-count rollback](../../deployment/scaled/README.md). Compare group positions and external effects before and after an upgrade, forced eviction and rollback. Run a sustained multi-pod soak against the agreed workload and document memory, lag, duplicates and latency. See [M6 evidence](M6-local.md).
4. Keep the shared Helm adapter deferred until the platform team supplies the integration point. The pilot decision requires staging evidence.
