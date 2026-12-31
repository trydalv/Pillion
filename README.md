<h1><img src="docs/assets/logo.svg" alt="" height="44" align="center">&nbsp; Pillion</h1>

**Publish to Kafka and process events safely and in order, without putting a Kafka client in your application.**

Pillion is a sidecar for Apache Kafka. A small Go process runs beside your application in the same pod. It handles Kafka connections, consumer groups, offsets, retries and schema checks. Your code publishes typed events and writes handlers.

**Publish** and get a receipt that says whether Kafka confirmed the event.

```kotlin
val event = Outgoing(
    id = "${order.id}-created",
    value = order,
    key = order.id.encodeToByteArray()
)
val receipt = messaging.publish("orders", orderCodec, event)
```

The ID belongs to this event, not to the order. Use the same one if you send the event again, and a new one for every other event. Events with the same key go to the same partition, which is what keeps them in order.

**Consume** with a handler.

```kotlin
messaging.subscribe("order-created", orderCodec) { event ->
    orderService.applyOnce(event.source, event.id, event.value)
}
```

When the handler returns, the work counts as done and its offset can be committed. If the application or sidecar crashes first, the event is delivered again. Handlers must tolerate duplicates.

> **Status: alpha.** The first version, [0.1.0-alpha.1](https://github.com/trydalv/Pillion/releases/tag/v0.1.0-alpha.1), is for evaluation. It is tested on local Kafka, including broker failures. It has not run in production or against a live Confluent Cloud cluster, and the v1 contract can still change.

## How it works

```mermaid
flowchart LR
    subgraph pod["Your pod"]
        app["<b>Your application</b><br/>handlers and typed events"]
        sidecar["<b>Pillion sidecar</b><br/>order, retries, commits<br/>schema checks, receipts"]
    end
    kafka[("<b>Kafka</b>")]
    registry["<b>Schema Registry</b>"]
    app <-->|"gRPC inside the pod"| sidecar
    sidecar <-->|"publish and consume"| kafka
    sidecar -.->|"check schemas"| registry
    style app fill:#4F46E5,stroke:#4F46E5,color:#fff
    style sidecar fill:#0D9488,stroke:#0D9488,color:#fff
    style pod fill:none,stroke:#64748B
```

Your application talks only to the sidecar and never holds Kafka credentials. The platform team configures topics, consumer groups and limits. Read the [architecture](docs/design/ARCHITECTURE.md) for the full design.

## Why it exists

A pillion is the passenger seat on a motorcycle. Your application drives and Pillion rides along.

Kafka clients leave difficult decisions to every application: what to do when a publish times out, when to commit, how to keep order while retrying, what to do with a bad event and how to shut down without losing work. Each team and language solves them again. This project moves those decisions into one process that a platform team can configure, test and upgrade.

It works only with Kafka. That keeps partitions, offsets, ordering and replay visible instead of hiding them behind a generic messaging API.

## What is supported

"Tested" means covered by automated tests on local Kafka. Follow the links for conditions and limits.

| Capability | Status | Details |
| --- | --- | --- |
| **Publishing** | | |
| Single events and streams | Tested | Streams are sent in batches of up to 64 events by default. [Publishing guide](sdk/README.md#publish-events) |
| Receipts | Tested | Each event is reported as published, rejected or unknown. Published means that all in-sync replicas confirmed it. |
| Keys, headers and deletes | Tested | Keys are passed on unchanged. A null value publishes a tombstone. |
| Schema and size checks | Tested | Unknown schemas and events over 1 MiB are rejected. Events must also fit the topic's own size limit. [Limits](docs/design/PROTOCOL.md#stream-lifecycle-and-compatibility) |
| **Consuming** | | |
| Ordered delivery per partition | Tested | At most one unfinished event per partition. A failed event stops the subscription and is never skipped. [Ordering checks](docs/evidence/transactions.md#schema-and-ordering-checks) |
| Ordered delivery per key | Tested | At most one unfinished event per key in a partition. Different keys run at the same time. A failed event stops the subscription for every key and is never skipped. Needs a version after 0.1.0-alpha.1. [Rules and limits](docs/design/ARCHITECTURE.md#order-and-throughput) |
| Unordered delivery | Tested | Events in one partition can be handled concurrently. |
| At-least-once processing | Tested | Offsets advance only past completed work. [Recovery results](docs/evidence/M6-local.md) |
| Retries | Tested | A handler that throws gets the event again, up to three attempts. Each failure is logged. Then the subscription stops and the application gets its own exception. [What a handler can throw](sdk/README.md#when-a-handler-fails) |
| Waiting for a repair | Tested | A subscription can pause for 30 seconds after three attempts and then try again, instead of stopping. Needs a version after 0.1.0-alpha.1. [Setting and limits](docs/operations/RECOVERY.md#operating-policy) |
| Quarantine and replay | Tested, unordered only | Rejected events can go to an approved topic. Replay is a reviewed, one-event procedure. [Runbook](docs/operations/RECOVERY.md) |
| **Both** | | |
| Avro with pinned schemas | Tested | A schema mismatch stops the stream before a handler runs. [Compatibility](docs/evidence/compatibility.md) |
| Transactional topics | Tested, read only | Only committed records are delivered. The sidecar does not write transactions. |
| Broker, application and sidecar failure | Tested | Three-broker tests with forced kills. [Recovery](docs/evidence/M6-local.md) and [restarts](docs/evidence/lifecycle.md) |
| Kotlin SDK | Tested | No Spring or other framework required. [Quick start](sdk/README.md) |
| Other languages | Contract only | The [gRPC contract](docs/design/PROTOCOL.md) is language-neutral and tested from Go. Kotlin has the only SDK. |
| Metrics and tracing | Tested locally | Prometheus metrics and OpenTelemetry traces. [Operations](docs/operations/OPERATIONS.md) |
| Kubernetes and Confluent Cloud | Template only | SASL/PLAIN over TLS and Schema Registry lookups are implemented. [Wiring guide](deployment/confluent/README.md) |
| Autoscaling on consumer lag | Template only | [KEDA](https://keda.sh/) adds workers when events pile up and removes them once the backlog clears. [How it works](#autoscaling) |

**Can you trust the files?** The SDK is signed. Every code change is checked for known vulnerabilities, and the released image is scanned again [every week](docs/evidence/vulnerability-scans.md). From the version after 0.1.0-alpha.1, anyone can [rebuild the SDK](docs/operations/RELEASING.md#rebuild-a-release) and get identical files.

### Choose an order

Each subscription uses one of three settings. It is the biggest choice for speed.

| | Any order | Order per key | Strict order |
| --- | --- | --- | --- |
| Two events with the same key | Can run at the same time | One after the other, as written | One after the other, as written |
| Two events with different keys | Can run at the same time | Can run at the same time | One at a time within a partition |
| Catching up, 5 ms of work per event | About 11,000 events per second | About 10,500 events per second | About 1,400 events per second |
| What sets the pace | How many events your application handles at once | The same, and the busiest key | The number of partitions |
| Fits | Events that stand alone | Updates to many separate things, such as orders | Changes that depend on each other across keys in the same partition |

Measured with 12 partitions, 256 keys, 64 events at once and one local broker, on the current `main` branch. The published 0.1.0-alpha.1 has no order per key and is slower in the other two. The [SDK guide](sdk/README.md#choose-an-order) has the full comparison.

### Autoscaling

**Why it is included.** A consumer can fall far behind while its CPU stays low, for example when handlers wait on a database. CPU-based scaling misses that. Lag, the number of events waiting in Kafka, shows it directly.

**When it kicks in.** KEDA is a separate Kubernetes add-on. It checks the consumer group's lag and changes the number of pods, each with your application and its own sidecar. The [example settings](deployment/scaled/lag.yaml) do the following:

| Situation | What happens |
| --- | --- |
| Normal traffic | Two pods run at all times. It does not scale to zero. |
| More than about 20,000 waiting events per pod | Pods are added, up to 12. With two pods, that is roughly 40,000 events in total. |
| Backlog clears | After five minutes of lower demand, one pod is removed per minute. |
| Lag cannot be read | After three failed checks, it falls back to two pods. |

The numbers are starting points to tune. Kafka gives each partition to one pod at a time, so pods beyond the partition count add nothing, and one busy partition cannot be split. New pods also need time to start, so very short bursts can pass before they help.

It is optional and off by default. The template has been checked offline, but not yet on a live cluster. Read the [setup and rollback guide](deployment/scaled/README.md) and the [scaling plan](docs/design/SCALING.md).

### Know before you try it

- **Existing topics need two headers.** Consumed records must carry `sidecar.source` and `sidecar.event-id`. The sidecar adds them when it publishes. Other producers must add them, or the subscription stops.
- **Topics must already exist.** Pillion never creates them, even if the broker allows it.
- **An unknown receipt is not retried for you.** The event may or may not be in Kafka. Your application decides whether to send it again.
- **Each publishing stream waits for one batch before sending the next.** This favors clear receipts over maximum throughput.
- **Avro only.** Schema references are not supported in Confluent mode.
- **Memory depends on compression.** In [load tests](docs/evidence/pod-limits.md) at the template's 512 MiB limit, consuming peaked at 115 MiB for typical messages and 245 MiB for extremely compressible ones. [Publishing](docs/evidence/publish-limits.md) peaked at 112 MiB. Test with your own data.
- **A broker failure causes a pause.** In [local tests](docs/evidence/coordinator-loss.md), delivery paused for 10 to 15 seconds when the broker coordinated the consumer group and about 8 seconds otherwise. Events can be delivered again if Kafka stays unreachable for longer than about 25 seconds. Publish receipts stalled for 7 to 12 seconds. Longer outages can produce unknown receipts.
- **Order per key depends on the partition.** A key must always go to the same partition, and adding partitions to a topic can move it. One busy key still runs one event at a time. The sidecar finishes up to 500 events before it takes more, so one slow key holds up the next ones. Events of other keys that finished behind an unfinished one are delivered again after a failure, and also after a normal shutdown or rollout.
- **Not offered:** exactly-once business effects, order across partitions, or topic and ACL management.

## What is being worked on

**Next, before a first pilot**

- Reading Avro topics that other applications write
- Clear errors for missing topics and configuration mistakes
- Metrics and traces that can be collected from outside the pod
- An overnight test with several sidecars
- Checks on Confluent Cloud with real Avro topics
- Measured limits per pod, plus readiness and alert wiring
- A staging rollout with rollback
- Autoscaling on a live cluster

**Later**

- Shared deployment template and simpler replay tools
- A second language SDK, chosen by demand
- Other Kafka providers and schema formats

The [milestones](docs/project/MILESTONES.md) track the details. New features must meet the [rules for additions](docs/design/ARCHITECTURE.md#direction).

## Alternatives

A sidecar costs memory in every pod, adds a local network hop and gives you another process to roll out. Another tool may suit you better.

| Option | Choose it when | How it differs |
| --- | --- | --- |
| Native Kafka client | You need the highest throughput or full control, and your teams know Kafka | No extra process. Each application owns commits, retries and shutdown. In [our benchmarks](docs/evidence/larger-deliveries.md) Pillion reaches 99% of its rate when handlers do 5 ms of work, but only about a third when they do nothing. |
| Shared in-house library | Nearly all services use one language | Simpler to run. Every application must upgrade, and each language needs its own implementation. |
| [Dapr](https://docs.dapr.io/developing-applications/building-blocks/pubsub/pubsub-overview/) | You want one API across many brokers, plus state, secrets and workflows | A broader runtime with a [Kafka component](https://docs.dapr.io/reference/components-reference/supported-pubsub/setup-apache-kafka/) that supports Avro. Check its [handling of exhausted retries](https://github.com/dapr/components-contrib/pull/4592). This project stops delivery instead. |
| [Kafka share consumers](https://kafka.apache.org/42/getting-started/upgrade/) | You want queue-style processing with per-record acknowledgement and do not need order | Built into Kafka and production-ready from 4.2. Record order is given up. |
| [Confluent REST Proxy](https://docs.confluent.io/platform/current/kafka-rest/index.html) | You need HTTP access, for example for occasional producers | A shared service. Consumer instances are tied to one proxy instance. |
| [Confluent Parallel Consumer](https://github.com/confluentinc/parallel-consumer) | You run on the JVM and want order per key without another process | A Java library. Its repository states that it is no longer maintained and links to an active fork. |

This project fits best when several teams or languages share Kafka, order matters and a platform team wants to own the Kafka behavior. Comparison checked on 30 December 2026. Check each project's current documentation before deciding.

## Install

Use the same version of both parts.

**The Kotlin SDK** is on Maven Central. It needs JDK 21.

```kotlin
dependencies {
    implementation("io.github.trydalv:pillion-kotlin:0.1.0-alpha.1")
}
```

**The sidecar image** is on GitHub's container registry. It runs on Linux x86-64.

```bash
docker pull ghcr.io/trydalv/pillion:0.1.0-alpha.1
```

The sidecar needs a configuration that names your topics, consumer groups and schemas. Start from the [Kubernetes template](deployment/confluent/README.md) and pin the image by the digest in the [release notes](https://github.com/trydalv/Pillion/releases/tag/v0.1.0-alpha.1).

## Try it

To see it work first, run the sample from a copy of this repository. You need Docker with Linux containers and PowerShell. The script starts a disposable Kafka broker, builds the SDK and runs the sample. No Kafka account is needed.

```powershell
.\sdk\test.ps1
```

Look for `M4_SDK_OK`. Continue with the [Kotlin quick start](sdk/README.md) or the [engine guide](engine/README.md).

## Documentation

| If you need to… | Read |
| --- | --- |
| Pick up implementation | [Agent handoff](AGENTS.md) and [milestones](docs/project/MILESTONES.md) |
| Choose or upgrade a library | [Dependency policy and approved components](docs/project/DEPENDENCIES.md) |
| Understand decisions, scope and failure handling | [Architecture](docs/design/ARCHITECTURE.md) |
| Implement the gRPC, Kotlin and Avro contracts | [Protocol](docs/design/PROTOCOL.md) |
| Scale a worker group and evaluate KEDA | [Scaling plan](docs/design/SCALING.md) and [Docker group test](bench/README.md#consumer-group-scaling) |
| Integrate Kubernetes, Argo CD and Confluent Cloud | [Wiring template](deployment/confluent/README.md) and [Operations](docs/operations/OPERATIONS.md) |
| Handle failed records and replay | [Recovery runbook](docs/operations/RECOVERY.md) and [M6 results](docs/evidence/M6-local.md) |
| Measure performance and test correctness | [Verification plan](docs/project/VERIFICATION.md) |

The [documentation index](docs/README.md) lists everything, including test evidence.

### Repository layout

| Folder | Contents |
| --- | --- |
| `engine/` | The Go sidecar and its broker tests |
| `sdk/` | The Kotlin SDK and sample application |
| `proto/`, `contract/` | The gRPC contract and its compatibility tests |
| `deployment/` | Kubernetes, autoscaling and monitoring templates |
| `bench/` | Benchmarks and load tests |
| `docs/` | Design, operations, project plans and evidence |
| `tools/` | Dependency checks, vulnerability scans and release scripts |

## License

[Apache License 2.0](LICENSE)

Apache Kafka is a trademark of the Apache Software Foundation. Pillion is an independent project and is not affiliated with or endorsed by the foundation.
