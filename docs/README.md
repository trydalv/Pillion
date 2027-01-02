# Documentation

[Back to the project](../README.md)

## Design

- [Architecture](design/ARCHITECTURE.md): decisions, scope, direction and failure handling
- [Protocol](design/PROTOCOL.md): the gRPC, Kotlin and Avro contracts
- [Scaling](design/SCALING.md): running more workers and autoscaling on lag
- [Upgrading the sidecar](design/SIDECAR-UPGRADES.md): a proposal for upgrades and the way back

## Operations

- [Deployment and operations](operations/OPERATIONS.md): rollout, pod lifecycle and diagnostics
- [Testing at work](operations/WORK-TESTS.md): every test from a work computer to a real topic, before a pilot. It uses the [test application](../bench/pilot/README.md)
- [Recovery](operations/RECOVERY.md): failed records and controlled replay
- [Moving to another topic or cluster](operations/MIGRATIONS.md): steps to plan for, not tried yet
- [Releasing](operations/RELEASING.md): publish the image and the Kotlin SDK

## Project

- [Roadmap](project/ROADMAP.md): where the project is and what comes next
- [Hardening before the pilot](project/HARDENING.md) covers configuration comparison, rollout checks and keeping a working rollback available.
- [Milestones](project/MILESTONES.md): decisions, and the original milestones with their evidence
- [Verification](project/VERIFICATION.md): what must be tested before a pilot
- [Engineering review](project/REVIEW.md): what the evidence supports and what is missing
- [Dependencies](project/DEPENDENCIES.md): approved components and how to change them

## Repository layout

| Folder | Contents |
| --- | --- |
| `engine/` | The Go sidecar and its broker tests |
| `sdk/` | The Kotlin SDK and sample application |
| `proto/`, `contract/` | The gRPC contract and its compatibility tests |
| `deployment/` | Kubernetes, autoscaling and monitoring templates |
| `examples/` | The first hour with Pillion |
| `bench/` | Benchmarks, load tests and the [test application](../bench/pilot/README.md) |
| `docs/` | Design, operations, project plans and evidence |
| `tools/` | Dependency checks, vulnerability scans and release scripts |

## Evidence

The [first local hardening results](evidence/hardening-local.md) follow the [baseline](evidence/hardening-baseline.md). See also [consumer rollout readiness](evidence/rollout-readiness.md).

Raw results are in [evidence/data](evidence/data).

- **Overview:** [checks before hardening](evidence/hardening-baseline.md), [a fresh look at the whole project](evidence/fresh-look.md), [a second opinion on alpha 3](evidence/second-opinion.md), [ASTRA round 2 handoff for alpha 4](evidence/ASTRA-round-2.md)
- **Performance:** [throughput at a glance](evidence/throughput.md), [comparison with a native client](evidence/benchmark-comparison.md), [first benchmarks](evidence/M1-local.md), [Kotlin worker](evidence/worker-benchmark.md), [ordered backlog recovery](evidence/ordered-recovery.md) and its [improvement](evidence/ordered-catch-up.md), [more events per delivery](evidence/larger-deliveries.md), [evenly spread events](evidence/even-traffic.md), [order per key](evidence/order-per-key.md), [pod limits](evidence/pod-limits.md), [publishing at the pod limits](evidence/publish-limits.md), [broker failure while consuming](evidence/coordinator-loss.md)
- **Correctness:** [contract](evidence/M2-local.md), [delivery engine](evidence/M3-local.md), [Kotlin SDK](evidence/M4-local.md), [compatibility](evidence/compatibility.md), [transactions, schemas and ordering](evidence/transactions.md), [failing handlers](evidence/handler-failures.md), [events that never finish](evidence/unfinished-events.md), [clear errors](evidence/clear-errors.md), [events from other applications](evidence/foreign-events.md)
- **Operations:** [cloud wiring](evidence/M5-local.md), [broker recovery](evidence/M6-local.md), [rollout and monitoring](evidence/M7-local.md), [first run on Kubernetes](evidence/kubernetes.md), [restarts](evidence/lifecycle.md), [upgrades between releases](evidence/sidecar-upgrades.md), [reconnecting to the sidecar](evidence/reconnecting.md), [many publishers](evidence/many-publishers.md), [alerts](evidence/alerts.md), [workers that say when they are not ready](evidence/worker-readiness.md), [metrics outside the pod](evidence/metrics-outside.md), [overnight with two sidecars](evidence/overnight.md), [new broker after a failure](evidence/leader-change.md), [quiet topics](evidence/quiet-topics.md)
- **Dependencies:** [policy review](evidence/dependency-policy.md), [automated checks](evidence/dependency-checks.md), [first release review](evidence/release-review.md), [second release review](evidence/release-review-2.md), [third release review](evidence/release-review-3.md), [fourth release review](evidence/release-review-4.md), [fifth release review](evidence/release-review-5.md), [sixth release review](evidence/release-review-6.md), [reproducible builds](evidence/reproducible-builds.md), [vulnerability scans](evidence/vulnerability-scans.md), [build and test tools](evidence/tool-review.md)
