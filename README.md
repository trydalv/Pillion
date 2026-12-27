# Kafka Sidecar

**M2 in progress. The v1 contract is a candidate.**

A Go sidecar for Kotlin and other applications that exchange large numbers of small Avro events through Confluent Cloud. Application teams publish typed events and implement handlers. The platform operates Kafka connectivity, delivery, recovery and observability.

Start with the [v1 contract and interoperability test](contract/README.md). For performance work see the [local Docker benchmark](bench/README.md) and [M1 evidence](docs/evidence/M1-local.md). The legacy server code, root Gradle build, examples and deployment manifests still belong to the Kotlin prototype at `5901687`. Do not deploy them as the new service. No new throughput or reliability claims have been measured.

## Start here

| If you need to… | Read |
| --- | --- |
| Pick up implementation | [Agent handoff](AGENTS.md) and [milestones](docs/MILESTONES.md) |
| Understand decisions, scope and failure handling | [Architecture](docs/ARCHITECTURE.md) |
| Implement the gRPC, Kotlin and Avro contracts | [Protocol](docs/PROTOCOL.md) |
| Scale a worker group and evaluate KEDA | [Scaling plan](docs/SCALING.md) and [Docker group test](bench/README.md#consumer-group-scaling) |
| Integrate Kubernetes, Argo CD and Confluent Cloud | [Operations](docs/OPERATIONS.md) |
| Measure performance and test correctness | [Verification plan](docs/VERIFICATION.md) |

## Intended developer experience

A service declares a named subscription. The platform maps that name to an authorized topic, stable group and Avro contract. A Kotlin handler can then look like this.

```kotlin
messaging.subscribe<OrderCreated>("order-created") { order ->
    orderService.process(order)
}
```

A successful return means the work is complete. A crash after applying business changes can cause redelivery. Handlers must tolerate duplicates. No Spring dependency, broker credentials, polling loop or offset arithmetic is required in the application.

## First engineering decision

Use franz-go for the prototype and retain the native Kotlin and Confluent Go benchmarks. The [local M1 evidence](docs/evidence/M1-local.md) supports a 64-record baseline for further tests. Repeated runs at 100,000 records/s showed substantial latency variation. Capacity and production resource budgets remain open.
