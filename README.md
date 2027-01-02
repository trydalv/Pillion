<h1><img src="docs/assets/logo.svg" alt="" height="44" align="center">&nbsp; Pillion</h1>

[![Sidecar checks](https://github.com/trydalv/Pillion/actions/workflows/sidecar.yaml/badge.svg?branch=main)](https://github.com/trydalv/Pillion/actions/workflows/sidecar.yaml?query=branch%3Amain)
[![Weekly vulnerability scan](https://github.com/trydalv/Pillion/actions/workflows/scan.yaml/badge.svg?branch=main)](https://github.com/trydalv/Pillion/actions/workflows/scan.yaml)
[![Version 0.1.0-alpha.6](docs/assets/version.svg)](https://github.com/trydalv/Pillion/releases/tag/v0.1.0-alpha.6)
[![License Apache 2.0](docs/assets/license.svg)](LICENSE)

**Publish to Kafka and process events safely and in order, without putting a Kafka client in your application.**

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/ride-dark.svg">
  <img src="docs/assets/ride-light.svg" width="840" alt="A scooter with two riders on a road called Kafka. Your application drives, and Pillion rides along.">
</picture>

Pillion is a sidecar for Apache Kafka. A small Go process runs beside your application in the same pod and takes care of connections, consumer groups, offsets, retries and schema checks. Your code publishes typed events and writes handlers.

[![Speed](docs/assets/buttons/speed.svg "How fast is it?")](#how-fast-is-it)
[![Can do](docs/assets/buttons/can.svg "What it can do")](#what-it-can-do)
[![Not yet](docs/assets/buttons/not-yet.svg "What it cannot do yet")](#what-it-cannot-do-yet)
[![Never](docs/assets/buttons/never.svg "What it will never do")](#what-it-will-never-do)
[![Trust](docs/assets/buttons/trust.svg "Can you trust it?")](#can-you-trust-it)
[![Install](docs/assets/buttons/install.svg)](#install)
[![Take part](docs/assets/buttons/take-part.svg)](#take-part)
[![Docs](docs/assets/buttons/docs.svg "Documentation")](#documentation)

> [!IMPORTANT]
> **Pillion is an alpha for evaluation.** The numbers come from tests on local Kafka. It has not run in production or against a live Confluent Cloud cluster, and the v1 contract can still change.

## What it looks like

**Publish** and get a receipt that says whether Kafka has the event.

```kotlin
val event = Outgoing(
    id = "${order.id}-created",
    value = order,
    key = order.id.encodeToByteArray()
)
val receipt = messaging.publish("orders", orderCodec, event)
```

**Consume** with a handler. When it returns, the event counts as done.

```kotlin
runWorker("shop-v1") {
    subscribe("order-created", orderCodec, EventOrder.KEY) { event ->
        orderService.applyOnce(event.source, event.id, event.value)
    }
}
```

After a crash, unfinished events are delivered again, so a handler has to recognize repeats by their source and ID. Events with the same key stay in order.

## How fast is it?

One pod, events of 1 KB, one local Kafka broker. Measured on 2 January 2027 with the code of alpha.6.

**Publishing**

| | Events per second | MB per second | Share of native |
| --- | ---: | ---: | ---: |
| Native client | 250,000 | 250 | 100% |
| Pillion, 16 streams | 62,000 | 62 | 25% |
| Pillion, 1 stream | 9,400 | 9 | 4% |

**Consuming**

| | Events per second | MB per second | Share of native |
| --- | ---: | ---: | ---: |
| Native client, 5 ms of work per event | 10,700 | 11 | 100% |
| Pillion, 5 ms of work per event | 10,500 | 11 | 98% |
| Native client, no work | 143,000 | 143 | 100% |
| Pillion, no work | 71,000 | 71 | 50% |

Most handlers do some work, such as a database call, so the first two rows are the usual case.

**Is that enough for you?** Few services need the maximum. These are averages over a day, so leave room for your peaks.

| You have | That is about |
| --- | ---: |
| 1 million events per day | 12 per second |
| 100 million events per day | 1,200 per second |
| 1 billion events per day | 11,600 per second |

- **Batching:** a stream sends up to 64 events together and waits for their receipts. More streams publish more. Consuming used 64 handlers at once and no order.
- **Machine:** the application and the sidecar shared 2 CPUs and 1.5 GiB. The native client had the same.
- **Delay:** a typical event is processed [7 ms](docs/evidence/even-traffic.md#results) after it was published, at 5,000 per second. A native client takes 2 ms.
- **Cost:** under steady traffic, your application and the sidecar use [two to three times](docs/evidence/even-traffic.md#processor-use) the CPU of an application with a native client.

A real cluster, with a network, encryption and copies, is slower for both. [All results](docs/evidence/throughput.md), also for events of 100 B and 10 KB.

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/how-it-works-dark.svg">
  <img src="docs/assets/how-it-works-light.svg" width="840" alt="Publishing: your application sends an event to Pillion, which checks the schema and the size, sends it to Kafka, waits until Kafka has stored it and returns a receipt that says published, rejected or unknown. Processing: Pillion reads events from Kafka, keeps the order you choose and gives them to your handler. When the handler returns, Pillion saves the progress, or tries again after a failure.">
</picture>

Every pod gets its own sidecar. Only the sidecar holds the Kafka key, and the platform team configures topics, groups and limits.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/where-it-runs-dark.svg">
  <img src="docs/assets/where-it-runs-light.svg" width="840" alt="Each pod holds your application with the Pillion SDK, and its own Pillion sidecar. They talk over gRPC inside the pod. Only the sidecar holds the Kafka key. It exchanges events with Kafka, compares its schemas with the Schema Registry at start, gets its settings and keys from a ConfigMap and a Secret set by the platform team, and offers metrics, logs and traces to your monitoring.">
</picture>

Inside, publishing and each subscription have their own path to Kafka. Pillion stores nothing itself. If a pod disappears, another one continues from the progress saved in Kafka.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/inside-pillion-dark.svg">
  <img src="docs/assets/inside-pillion-light.svg" width="840" alt="Inside Pillion, publishing first checks the schema and the size and then uses one producer that all calls share. Each subscription has its own consumer and its own order and retries. A subscription without order can send rejected events to a quarantine topic, if you allow it. Pillion stores nothing itself: Kafka keeps the events and the progress.">
</picture>

Read the [architecture](docs/design/ARCHITECTURE.md) for the full design.

## Why it exists

A pillion is the passenger seat on a motorcycle. Your application drives and Pillion rides along.

A Kafka client leaves hard decisions to every application: when to commit, what to do when a publish times out, how to keep order while retrying and how to stop without losing work. Each team and language solves them again. Pillion makes those decisions once, in a process that a platform team can configure, test and upgrade.

## What it can do

Automated tests on local or simulated Kafka cover everything here. The numbers come from single machines, not from production.

| It can… | How we know |
| --- | --- |
| **Tell you what happened to every event:** published, rejected or unknown | The receipts matched Kafka in [21 test runs](docs/evidence/publish-limits.md#after-the-change) |
| **Keep the order you choose:** [strict, per key or none](#choose-an-order) | [19,200 events](docs/evidence/order-per-key.md#safety-checks) stayed in order while partitions moved between two sidecars |
| **Keep events safe in a crash** | Every code change is tested by killing a broker, the application and the sidecar |
| **Upgrade and go back while events flow** | On a small Kubernetes cluster, [13,505 events](docs/evidence/sidecar-upgrades.md#with-every-change) arrived through five changes of version, none missing or repeated |
| **Carry on after a broker failure** | [5 to 14 seconds](docs/evidence/leader-change.md#with-the-whole-sidecar) of pause, with nothing missing or repeated |
| **Stop when a handler keeps failing**, and [tell you why](sdk/README.md#when-a-handler-fails) | After [0.2 to 0.4 seconds](docs/evidence/handler-failures.md#results), with nothing lost |
| **Work with other Kafka clients** | A Java client [read every event](docs/evidence/compatibility.md#local-result), and Pillion reads [Avro events from others](docs/evidence/foreign-events.md#safety-checks) |
| **Fit into a small pod** | The sidecar peaked at [163 MiB](docs/evidence/order-per-key.md#memory-and-broker-failures) with typical events and [395 MiB](docs/evidence/many-publishers.md#results) in the hardest test. The template allows 512 MiB. |

It also:

- refuses unknown schemas and events over 1 MiB before they reach Kafka
- says [what is wrong](sdk/README.md#when-a-subscription-cannot-run) when a topic is missing or access is denied
- can set rejected events aside for a [reviewed replay](docs/operations/RECOVERY.md), when order does not matter
- delivers only committed events from transactional topics
- offers Prometheus metrics, OpenTelemetry traces and logs, and needs no framework such as Spring

### Choose an order

Each subscription has one of three settings. It is the biggest choice for speed.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/orders-dark.svg">
  <img src="docs/assets/orders-light.svg" width="840" alt="The same six events with the keys A, B and C in one partition. In any order, all are handled at once. With order per key, the events of each key follow one another while different keys run side by side. In strict order, all six are handled one after the other.">
</picture>

| | Any order | Order per key | Strict order |
| --- | --- | --- | --- |
| Runs at the same time | Everything | Events with different keys | One event per partition |
| Catching up, 5 ms of work per event | About 11,000 per second | About 10,500 per second | About 1,400 per second |
| Fits | Events that stand alone | Updates to many separate things, such as orders | Changes that depend on each other across keys |

Measured with 12 partitions, 256 keys and 64 events at once. The [SDK guide](sdk/README.md#choose-an-order) has the full comparison.

## Subscriptions that recover or say so

Versions are rolled out, sidecars restart and handlers fail. From version 0.1.0-alpha.6, a worker gets its subscriptions back by itself, or it ends and Kubernetes hears about it.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/subscriptions-dark.svg">
  <img src="docs/assets/subscriptions-light.svg" width="840" alt="Three situations over time. A new version starts: in the new pod, Pillion starts, the application opens its subscriptions and the pod becomes ready. Only then does the old pod finish its work and stop. A new version cannot open its subscriptions: its pod is not ready, the rollout stops and the old pod keeps reading events. Pillion restarts: the application keeps running and looks for Pillion, the pod is not ready meanwhile, and then the subscriptions open again.">
</picture>

The [worker template](deployment/confluent/worker.yaml) requires 30 seconds of readiness before removing old capacity. Use the [probe for your sidecar version](docs/operations/OPERATIONS.md#what-readiness-proves).

**What it supports now**

| | What it does | What we saw |
| --- | --- | --- |
| **[Readiness check](docs/operations/OPERATIONS.md#what-readiness-proves)** | Tells Kubernetes whether every subscription is open. A version that cannot open them does not replace the old one. | On a small cluster, the rollout stopped and the old pod [read all 9,112 events](docs/evidence/worker-readiness.md#on-kubernetes) |
| **[`runWorker`](sdk/README.md#run-a-worker)** | Runs a process that only handles events. It lets handlers finish when the pod stops, and ends with an error when a subscription fails. | Tested with [real processes and signals](docs/evidence/worker-readiness.md#checks-that-stay) |
| **Fast reconnect** | Finds the sidecar again by itself | Open again [within 5 seconds](docs/evidence/reconnecting.md#how-long-it-takes), on simulated Kafka. Before, it could take more than half a minute. |
| **[Alert](docs/evidence/alerts.md#a-subscription-that-does-not-come-back)** | Reports a subscription that is missing later | Fired after about three minutes, in one trial |

Ready means that the subscription is open, not that Kafka can be reached. None of this has run on Confluent Cloud yet.

**What we aim for later**

The sidecar now knows which subscriptions should be open and which ones are. We want to build on that:

- an alert while Kafka cannot be reached
- a time limit for each event, instead of one for up to 500 events together
- new schemas without a rollout
- replacing only Pillion without restarting the application, [if a pilot needs it](docs/design/SIDECAR-UPGRADES.md#not-now)

These are plans without dates. The [roadmap](docs/project/ROADMAP.md) has the rest.

## What it cannot do yet

| | How it is today |
| --- | --- |
| **Next, before a first pilot** | |
| Proof in production | It has run on [a small Kubernetes cluster](docs/evidence/kubernetes.md), but not with real users or Confluent Cloud. |
| Upgrades on a real platform | Every code change is tested by [upgrading and going back](docs/evidence/sidecar-upgrades.md#with-every-change) on a small Kubernetes cluster while events flow. Argo CD and Confluent Cloud took no part. |
| Rollout checks | Alpha.6 can [pass readiness without Kafka](docs/evidence/hardening-baseline.md#readiness-without-kafka). The [stronger consumer check](docs/evidence/rollout-readiness.md) and [batch shutdown fix](docs/evidence/hardening-local.md) are in source and still need a cluster rehearsal. |
| Slow handlers | Up to 500 events share a limit of 10 seconds, or 15 if you set it. An event that is not finished [three times](docs/evidence/unfinished-events.md) stops the subscription. |
| **Later** | |
| Other formats | Only Avro works, without schema references on Confluent. |
| New schemas without a rollout | An event with an unknown schema stops the subscription. |
| Other languages | Kotlin has the only SDK. Others can use the [gRPC contract](docs/design/PROTOCOL.md). |
| **Nothing decided yet** | |
| Long Kafka outages | After about 15 seconds without Kafka, receipts can be unknown. After about 25, events can be delivered again. |
| Retry history | A subscription [remembers](docs/evidence/ASTRA-round-2.md) up to 1,000 failed events that are not resolved. One more stops it. |

Did you run into something else? Please [tell us](https://github.com/trydalv/Pillion/issues).

## What it will never do

These follow from the design.

| It will never… | What to do instead |
| --- | --- |
| **Match a native client one to one.** Every event passes through a second process, which costs [time and CPU](docs/evidence/even-traffic.md). | Use a native client if every core or millisecond counts. |
| **Give you control of offsets, commits or partitions** | Use a native client. |
| **Handle every event exactly once.** After a crash, nobody knows whether your handler had finished. | Recognize repeats by source and ID. |
| **Keep order across partitions.** Kafka does not either. | Give related events the same key. |
| **Skip a failing event on its own.** It would be lost without anyone noticing. | Reject it in the handler and set up [quarantine](docs/operations/RECOVERY.md). |
| **Decide what to do about an unknown receipt** | Check first, or send it again with the same ID. |
| **Create topics, permissions or schemas** | Use your platform's own tools. |
| **Connect to other message systems** | See the [alternatives](#alternatives). |

## Can you trust it?

- **Everything is open:** the code, the tests, the results and the release process.
- **Tested with failures.** Two sidecars handled five million events [overnight](docs/evidence/overnight.md) while brokers, sidecars and applications were stopped 429 times. Nothing was lost or out of order within its key.
- **No hidden traffic.** The sidecar connects only to the systems you configure, and the SDK only to the sidecar.
- **Scanned and repeatable.** Known vulnerabilities are checked with every code change and [every week](docs/evidence/vulnerability-scans.md). Anyone can [rebuild the SDK](docs/operations/RELEASING.md#rebuild-a-release) and get identical files.
- **Not there yet.** The sidecar image is not signed, and nobody outside the project has reviewed its security.

## Install

Use the same version of both parts. The SDK needs JDK 21. The image runs on Linux, on x86-64 and ARM.

```kotlin
dependencies {
    implementation("io.github.trydalv:pillion-kotlin:0.1.0-alpha.6")
}
```

```bash
docker pull ghcr.io/trydalv/pillion:0.1.0-alpha.6
```

**Try it first.** The [orders example](examples/orders/README.md) starts Kafka and Pillion with one command, and the application runs in your editor. Continue with the [SDK guide](sdk/README.md).

**In a cluster**, start from the [Kubernetes template](deployment/confluent/README.md) and pin the image by the digest in the [release notes](https://github.com/trydalv/Pillion/releases/tag/v0.1.0-alpha.6). There is also an optional template for [autoscaling](deployment/scaled/README.md) by the number of waiting events. It has not been tried on a live cluster.

## Alternatives

| Option | Choose it when |
| --- | --- |
| **Native Kafka client** | You need the highest throughput or full control, and your teams know Kafka. |
| **Shared in-house library** | Nearly all services use one language, and every application can upgrade when the library does. |
| **[Dapr](https://docs.dapr.io/developing-applications/building-blocks/pubsub/pubsub-overview/)** | You want one API across many brokers, plus state, secrets and workflows. |
| **[Kafka share consumers](https://kafka.apache.org/42/getting-started/upgrade/)** | You want queues with a confirmation for each event, and do not need order. Needs Kafka 4.2. |
| **[Confluent REST Proxy](https://docs.confluent.io/platform/current/kafka-rest/index.html)** | You need HTTP access, for example for occasional producers. |
| **[Confluent Parallel Consumer](https://github.com/confluentinc/parallel-consumer)** | You run on the JVM and want order per key without another process. Its repository says that it is no longer maintained and links to an active fork. |

Pillion fits best when several teams share Kafka, order matters and a platform team wants to own the Kafka behavior. Checked on 30 December 2026.

## Take part

Pillion is free and open source, and no paid version is planned. You can help without writing code: [tell us](https://github.com/trydalv/Pillion/issues) what was unclear or broken, describe a problem you have with Kafka, or [repeat our benchmarks](bench/perf/README.md). Worse results are especially welcome. Please open an issue before you start on anything larger than a small fix.

## Documentation

| If you want to… | Read |
| --- | --- |
| Use the SDK | [SDK guide](sdk/README.md) |
| Run it on Kubernetes and Confluent Cloud | [Template](deployment/confluent/README.md) and [operations](docs/operations/OPERATIONS.md) |
| Test it in your own environment | [Tests at work](docs/operations/WORK-TESTS.md) |
| Handle failed events | [Recovery](docs/operations/RECOVERY.md) |
| Understand the design | [Architecture](docs/design/ARCHITECTURE.md) and [protocol](docs/design/PROTOCOL.md) |
| Work on Pillion | [Agent handoff](AGENTS.md), [roadmap](docs/project/ROADMAP.md) and [dependency policy](docs/project/DEPENDENCIES.md) |

The [documentation index](docs/README.md) lists everything, including all test evidence and the [folders of this repository](docs/README.md#repository-layout).

## License

[Apache License 2.0](LICENSE). If you share your own version of Pillion, pass on the credits in [NOTICE](NOTICE) with it.

Apache Kafka is a trademark of the Apache Software Foundation. Pillion is an independent project and is not affiliated with or endorsed by the foundation.
