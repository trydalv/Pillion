# Kafka Sidecar

**Local prototype, v1 candidate.** Local Kafka checks covered [transaction visibility, schema mismatches and ordering](docs/evidence/transactions.md). The packaged Kotlin worker [recovered after graceful and forced sidecar restarts](docs/evidence/lifecycle.md). Pinned bindings require a matched SDK, schema bundle and engine. Production capacity, compatibility with existing topics and live rollout remain open. See the [engineering review](docs/REVIEW.md) and [revised plan](docs/MILESTONES.md).

A Go sidecar for Kotlin and other applications that exchange large numbers of small Avro events through Confluent Cloud. Application teams publish typed events and implement handlers. The platform operates Kafka connectivity, delivery, recovery and observability.

Start with the [Kotlin SDK quick start](sdk/README.md), [Go delivery engine and local Kafka test](engine/README.md) and the [v1 contract and interoperability test](contract/README.md). For performance work start with the [packaged Kotlin SDK and native Kafka comparison](bench/perf/README.md). The [original Docker benchmark](bench/README.md) and [M1 evidence](docs/evidence/M1-local.md) cover the earlier prototype. The legacy server code, root Gradle build, examples and historical deployment manifests still belong to the Kotlin prototype at `5901687`. Do not deploy them as the new service.

The long-term aim is a refined, Kafka-only sidecar that gives application teams safe ordered consumption from any language. Read the [direction and rules for additions](docs/ARCHITECTURE.md#direction).

## Start here

| If you need to… | Read |
| --- | --- |
| Pick up implementation | [Agent handoff](AGENTS.md) and [milestones](docs/MILESTONES.md) |
| Choose or upgrade a library | [Dependency policy and approved components](docs/DEPENDENCIES.md) |
| Understand decisions, scope and failure handling | [Architecture](docs/ARCHITECTURE.md) |
| Implement the gRPC, Kotlin and Avro contracts | [Protocol](docs/PROTOCOL.md) |
| Scale a worker group and evaluate KEDA | [Scaling plan](docs/SCALING.md) and [Docker group test](bench/README.md#consumer-group-scaling) |
| Integrate Kubernetes, Argo CD and Confluent Cloud | [Wiring template](deployment/confluent/README.md) and [Operations](docs/OPERATIONS.md) |
| Handle failed records and replay | [Recovery runbook](docs/RECOVERY.md) and [M6 results](docs/evidence/M6-local.md) |
| Measure performance and test correctness | [Verification plan](docs/VERIFICATION.md) |

## Kotlin developer experience

A service declares a named subscription. The platform maps that name to an authorized topic, stable group and Avro contract. The [runnable sample](sdk/sample/src/main/kotlin/Transfer.kt) supplies the codec. With a configured codec and a duplicate-safe handler, the SDK call looks like this.

```kotlin
messaging.subscribe("order-created", orderCodec) { event ->
    orderService.applyOnce(event.source, event.id, event.value)
}
```

A successful return means the work is complete. A crash after applying business changes can cause redelivery. Handlers must tolerate duplicates. No Spring dependency, broker credentials, polling loop or offset arithmetic is required in the application.

## Performance decision

Use franz-go for the prototype and retain the native Kotlin and Confluent Go benchmarks. The [local M1 evidence](docs/evidence/M1-local.md) supports a 64-record baseline for further tests. Repeated runs at 100,000 records/s showed substantial latency variation. The early benchmark used a different publisher. Measure the packaged SDK and current engine together before sizing workers.
