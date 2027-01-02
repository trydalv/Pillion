<h1><img src="docs/assets/logo.svg" alt="" height="44" align="center">&nbsp; Pillion</h1>

[![Sidecar checks](https://github.com/trydalv/Pillion/actions/workflows/sidecar.yaml/badge.svg?branch=main)](https://github.com/trydalv/Pillion/actions/workflows/sidecar.yaml?query=branch%3Amain)
[![Weekly vulnerability scan](https://github.com/trydalv/Pillion/actions/workflows/scan.yaml/badge.svg?branch=main)](https://github.com/trydalv/Pillion/actions/workflows/scan.yaml)
[![Version 0.1.0-alpha.5](docs/assets/version.svg)](https://github.com/trydalv/Pillion/releases/tag/v0.1.0-alpha.5)
[![License Apache 2.0](docs/assets/license.svg)](LICENSE)

**Publish to Kafka and process events safely and in order, without putting a Kafka client in your application.**

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/ride-dark.svg">
  <img src="docs/assets/ride-light.svg" width="840" alt="A scooter with two riders on a road called Kafka. Your application drives, and Pillion rides along.">
</picture>

Pillion is a sidecar for Apache Kafka. A small Go process runs beside your application in the same pod. It handles Kafka connections, consumer groups, offsets, retries and schema checks. Your code publishes typed events and writes handlers.

It is free and open source, and you are welcome to [take part](#take-part).

[![Can do](docs/assets/buttons/can.svg "What it can do")](#what-it-can-do)
[![Not yet](docs/assets/buttons/not-yet.svg "What it cannot do yet")](#what-it-cannot-do-yet)
[![Never](docs/assets/buttons/never.svg "What it will never do")](#what-it-will-never-do)
[![Trust](docs/assets/buttons/trust.svg "Can you trust it?")](#can-you-trust-it)
[![Install](docs/assets/buttons/install.svg)](#install)
[![Take part](docs/assets/buttons/take-part.svg)](#take-part)
[![Docs](docs/assets/buttons/docs.svg "Documentation")](#documentation)

| [99%](docs/evidence/larger-deliveries.md#results) | [7 ms](docs/evidence/even-traffic.md#results) | [0](docs/evidence/leader-change.md#with-the-whole-sidecar) |
| :---: | :---: | :---: |
| of a native client's rate when handlers do real work | from publishing to processed for a typical event in even traffic. A native client takes 2 ms | events lost or repeated in 24 runs with a killed broker |

The trade-off is a second process in every pod. Under steady traffic, your application and the sidecar together use about [two to three times](docs/evidence/even-traffic.md#processor-use) the CPU of an application with a native client.

> [!IMPORTANT]
> **Pillion is an alpha for evaluation.** The numbers come from tests on local Kafka. It has not run in production or against a live Confluent Cloud cluster, and the v1 contract can still change.

## What it looks like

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

## How it works

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/how-it-works-dark.svg">
  <img src="docs/assets/how-it-works-light.svg" width="840" alt="Publishing: your application sends an event to Pillion, which checks the schema and the size, sends it to Kafka, waits until Kafka has stored it and returns a receipt that says published, rejected or unknown. Processing: Pillion reads events from Kafka, keeps the order you choose and gives them to your handler. When the handler returns, Pillion saves the progress, or tries again after a failure.">
</picture>

## Architecture

**Where it runs.** Every pod gets its own sidecar, so applications never share a sidecar, its keys or its limits.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/where-it-runs-dark.svg">
  <img src="docs/assets/where-it-runs-light.svg" width="840" alt="Each pod holds your application with the Pillion SDK, and its own Pillion sidecar. They talk over gRPC inside the pod. Only the sidecar holds the Kafka key. It exchanges events with Kafka, compares its schemas with the Schema Registry at start, gets its settings and keys from a ConfigMap and a Secret set by the platform team, and offers metrics, logs and traces to your monitoring.">
</picture>

Your application talks only to the sidecar and never holds Kafka credentials. On Confluent Cloud, the sidecar compares its schemas with the Schema Registry when it starts. The platform team configures topics, consumer groups and limits.

**Inside the sidecar.** Publishing and each subscription have their own path to Kafka.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/inside-pillion-dark.svg">
  <img src="docs/assets/inside-pillion-light.svg" width="840" alt="Inside Pillion, publishing first checks the schema and the size and then uses one producer that all calls share. Each subscription has its own consumer and its own order and retries. A subscription without order can send rejected events to a quarantine topic, if you allow it. Pillion stores nothing itself: Kafka keeps the events and the progress.">
</picture>

There is no extra database or control service to run. If a pod disappears, another one continues from the progress saved in Kafka, and unfinished events are delivered again. Read the [architecture](docs/design/ARCHITECTURE.md) for the full design.

## Why it exists

A pillion is the passenger seat on a motorcycle. Your application drives and Pillion rides along.

Kafka clients leave difficult decisions to every application: what to do when a publish times out, when to commit, how to keep order while retrying, what to do with a bad event and how to shut down without losing work. Each team and language solves them again. This project moves those decisions into one process that a platform team can configure, test and upgrade.

It works only with Kafka. That keeps partitions, offsets, ordering and replay visible instead of hiding them behind a generic messaging API.

## What it can do

Automated tests on local Kafka cover everything in the table and the list below. In the [benchmarks](docs/evidence/benchmark-comparison.md#setup), a separate reader also checked about 15 million events and found none missing or repeated.

Each number comes from a test on a single machine between 29 December 2026 and 1 January 2027, not from production. Most of them were measured with version 0.1.0-alpha.2, and they will change as the project does.

| It can… | How we know |
| --- | --- |
| **Keep up with a native client** when handlers do real work, such as a database call | [**99%**](docs/evidence/larger-deliveries.md#results) of its rate with 5 ms of work per event, in any order |
| **Deliver quickly** under steady traffic | [**7 ms**](docs/evidence/even-traffic.md#results) from publishing to processed for a typical event, at 5,000 evenly spread events per second. A native client takes 2 ms. In bursts of 64 it is 5 ms against 4 ms. |
| **Tell you what happened to every event:** published, rejected or unknown | A separate reader compared the receipts with Kafka in [**21 test runs**](docs/evidence/publish-limits.md#after-the-change) and found no difference |
| **Keep the order you choose:** [strict, per key or none](#choose-an-order) | [**19,200 events**](docs/evidence/order-per-key.md#safety-checks) stayed in order while partitions moved between two sidecars, on simulated Kafka |
| **Keep events safe in a crash.** Unfinished events are delivered again. | Every code change is tested by killing a broker, the application and the sidecar. One run accounted for [**all 14,400**](docs/evidence/M6-local.md#repeat-with-m7-changes) events. |
| **Stop early when a handler keeps failing or never finishes**, and [tell you why](sdk/README.md#when-a-handler-fails) | With every event failing, a subscription stopped after [**0.2 to 0.4 seconds**](docs/evidence/handler-failures.md#results) in 24 runs on simulated Kafka, and nothing was lost. |
| **Carry on after a broker failure** | [**5 to 14 seconds**](docs/evidence/leader-change.md#with-the-whole-sidecar) of pause in 9 runs with a killed broker, and nothing missing or repeated |
| **Publish what any Kafka client can read** | A Java client read every event, and [**127 of 127**](docs/evidence/compatibility.md#local-result) events with a key were in the same partition as its own |
| **Fit into a small pod** | The sidecar peaked at [**163 MiB**](docs/evidence/order-per-key.md#memory-and-broker-failures) with typical events, and at 311 MiB with extremely compressible ones. With 32 publishers of 900 KB events it was [395 MiB](docs/evidence/many-publishers.md#results). The template allows 512 MiB. |

It also:

- refuses unknown schemas and events over 1 MiB before they reach Kafka
- says [what is wrong](sdk/README.md#when-a-subscription-cannot-run) when a topic is missing, access is denied or a setting does not fit, instead of staying silent ([tests](docs/evidence/clear-errors.md#safety-checks))
- takes `publish` calls from [many places at once](docs/evidence/many-publishers.md), such as every request of a web service, at up to 5,300 single events per second
- lets a subscription [wait and try again](docs/operations/RECOVERY.md#operating-policy) instead of stopping, if you prefer that
- sets rejected events aside in an approved topic when order does not matter, with a [reviewed way to replay them](docs/operations/RECOVERY.md)
- delivers only committed events from transactional topics
- reads [Avro events that other applications wrote](sdk/README.md#read-topics-from-other-applications) ([tests](docs/evidence/foreign-events.md#safety-checks))
- works in any Kotlin application, without Spring or another framework
- offers Prometheus metrics, OpenTelemetry traces and logs

The [SDK guide](sdk/README.md) shows how to use it.

### Choose an order

Each subscription uses one of three settings. It is the biggest choice for speed.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/orders-dark.svg">
  <img src="docs/assets/orders-light.svg" width="840" alt="The same six events with the keys A, B and C in one partition. In any order, all are handled at once. With order per key, the events of each key follow one another while different keys run side by side. In strict order, all six are handled one after the other.">
</picture>

| | Any order | Order per key | Strict order |
| --- | --- | --- | --- |
| Two events with the same key | Can run at the same time | One after the other, as written | One after the other, as written |
| Two events with different keys | Can run at the same time | Can run at the same time | One at a time within a partition |
| Catching up, 5 ms of work per event | About 11,000 events per second | About 10,500 events per second | About 1,400 events per second |
| What sets the pace | How many events your application handles at once | The same, and the busiest key | The number of partitions |
| Fits | Events that stand alone | Updates to many separate things, such as orders | Changes that depend on each other across keys in the same partition |

Measured with 12 partitions, 256 keys, 64 events at once and one local broker. Order per key needs version 0.1.0-alpha.2 or later. The [SDK guide](sdk/README.md#choose-an-order) has the full comparison.

## Subscriptions that recover or say so

Opening a subscription once is easy. What matters is what happens when something changes: a new version is rolled out, the sidecar restarts or a handler keeps failing. From version 0.1.0-alpha.6, a worker either gets its subscriptions back by itself, or it ends and Kubernetes hears about it. Your application only names its subscriptions and handles events.

```kotlin
runWorker("shop-v1") {
    subscribe("order-created", orderCodec, EventOrder.KEY) { event ->
        orderService.applyOnce(event.source, event.id, event.value)
    }
}
```

**What it supports now**

| | What happens | What we saw |
| --- | --- | --- |
| **[A readiness check](docs/operations/OPERATIONS.md#what-readiness-proves)** | The sidecar tells Kubernetes whether the application has every configured subscription open. The application needs no code for it. | Workers whose subscription was refused or never opened [were never ready](docs/evidence/worker-readiness.md#what-we-tried), on simulated Kafka |
| **A rollout that stops by itself** | With that check, a new version that cannot open its subscriptions does not replace the old one. | On a small Kubernetes cluster, the old pod [stayed and read all 9,112 events](docs/evidence/worker-readiness.md#on-kubernetes) |
| **[`runWorker`](sdk/README.md#run-a-worker)** | Runs a whole process that only handles events. It lets running handlers finish when the pod stops. If a subscription fails, it ends with an error, so Kubernetes starts it again. | Tests with [real processes and signals](docs/evidence/worker-readiness.md#checks-that-stay) run with every code change |
| **A fast reconnect** | When the sidecar comes back, the SDK finds it by itself. This also works without `runWorker`. | After 10 to 90 seconds without a sidecar, subscriptions were open again [within 5 seconds](docs/evidence/reconnecting.md#how-long-it-takes), on simulated Kafka. Before, it could take more than half a minute. |
| **[An alert](docs/evidence/alerts.md#a-subscription-that-does-not-come-back)** | Prometheus reports a subscription that is missing later, long after a rollout. | It fired about three minutes after the problem began, in one trial |

Three limits to know:

- **Ready does not mean that Kafka works.** It means that the application and its sidecar agree and the subscription is open. Kafka can still be out of reach.
- **A missing topic shows after about ten seconds.** Until then the pod is ready, so keep the `minReadySeconds` of the [template](deployment/confluent/worker.yaml).
- **None of this has run on Confluent Cloud**, and on Kubernetes we tried only a version that never opens its subscription.

**What we aim for later**

The sidecar now knows which subscriptions should be open and which ones are. We want to build on that. These are plans without dates, not promises, and the tests on Confluent Cloud can change their order.

- **An alert while Kafka cannot be reached.** Today only the log says so.
- **A time limit for each event**, instead of one for up to 500 events together. Then one slow handler no longer uses up the time of the others.
- **New schemas without a rollout.** Today an unknown schema stops the subscription.
- **Replacing only Pillion, or changing its settings, without restarting the application.** We will do this only [if a pilot needs it](docs/design/SIDECAR-UPGRADES.md#not-now), because replacing the whole pod pauses consuming for less time.

## What it cannot do yet

These are the limits today, sorted by what happens with them. If you run into one that is missing here, please [tell us](https://github.com/trydalv/Pillion/issues).

| Next, before a first pilot | How it is today |
| --- | --- |
| **Proof in production** | It has not run with real users. It has run [on a small Kubernetes cluster](docs/evidence/kubernetes.md), but the Confluent Cloud login, its [template](deployment/confluent/README.md) and [autoscaling](#autoscaling) have not been tried on a live one. |
| **Upgrades on a real platform** | Going to a new version and back [lost nothing](docs/evidence/sidecar-upgrades.md) between real releases on simulated Kafka. Argo CD and Confluent Cloud took no part. Up to 0.1.0-alpha.5, a pod whose subscription does not come back [looks healthy](docs/evidence/sidecar-upgrades.md#a-failed-upgrade-can-look-healthy) to Kubernetes. Later versions have a [check that stops the rollout](#subscriptions-that-recover-or-say-so). |

| Later | How it is today |
| --- | --- |
| **Other formats** | Only Avro works, without schema references on Confluent. |
| **New schemas without a rollout** | Every schema has to be configured before anyone uses it. An event with an unknown one stops the subscription. |
| **Other languages** | Kotlin has the only SDK. Others can use the [gRPC contract](docs/design/PROTOCOL.md) directly, which is tested from Go. |

| Nothing decided yet | How it is today |
| --- | --- |
| **Retry history** | Each subscription [remembers](docs/evidence/ASTRA-round-2.md) up to 1,000 unresolved failed positions across reconnects. Another distinct failure at capacity stops the stream for investigation. |
| **Slow events** | The sidecar takes up to **500 events** at a time and finishes them before it takes more. After **10 seconds**, or 15 if you set it, unfinished events are delivered again. One that is not finished [three times](docs/evidence/unfinished-events.md) stops the subscription. |
| **Publishing speed** | It reaches [**77%**](docs/evidence/benchmark-comparison.md#as-fast-as-possible) of a native client's rate. Each stream waits until one batch is confirmed before it sends the next. |
| **Long Kafka outages** | After about **15 seconds** without Kafka, receipts can be unknown. After about **25 seconds**, events can be delivered again. |

## What it will never do

These follow from the design, so do not wait for them.

| It will never… | Why, and what to do instead |
| --- | --- |
| **Match a native client one to one** | Every event passes through a second process. At 5,000 evenly spread events per second that took [**0.44 instead of 0.24**](docs/evidence/even-traffic.md#processor-use) CPU cores, and at 1,000 it took 0.35 instead of 0.11. Each event also takes **1 to 5 ms** longer, [depending on how evenly they come](docs/evidence/even-traffic.md#results). When handlers do nothing, it catches up at **36%** of the native rate, or less if order matters. We can narrow the gap, but not close it.<br>*Use a native client if every core or millisecond counts.* |
| **Give you full control of Kafka** | Your code does not control offsets, commits or partitions. That is what keeps it simple.<br>*Use a native client.* |
| **Run without extra resources** | Every pod runs a second process with its own memory, configuration and upgrades.<br>*Use a shared library if all your services use one language.* |
| **Handle every event exactly once** | After a crash, nobody can know whether your handler had finished, so the event comes again. Without strict order, some finished events also come again after a normal restart.<br>*Recognize repeats by source and ID.* |
| **Keep order across partitions** | Kafka does not either. Adding partitions can also move a key to another one.<br>*Give related events the same key.* |
| **Skip a failing event on its own** | It would be lost without anyone noticing.<br>*Reject it in the handler and set up [quarantine](docs/operations/RECOVERY.md).* |
| **Decide what to do about an unknown receipt** | The event may already be in Kafka. Only you know if a second copy does harm.<br>*Check first, or send it again with the same ID.* |
| **Create topics, permissions or schemas** | That belongs in your platform's own tools, even if the broker would allow it.<br>*Create them before you deploy.* |
| **Connect to other message systems** | Staying with Kafka keeps partitions, order and replay visible.<br>*See the [alternatives](#alternatives).* |

## What is being worked on

The hope is that a team can start with Pillion on its own, and that it comes close to a native client where that matters. These are plans without dates, not promises.

**Now, before a first pilot**

- Tests on Confluent Cloud with real Avro topics, with upgrade, rollback and alerts

**Next**

- Less setup for schemas, and help with testing and with moving a running consumer
- More time for slow handlers
- An alert for a subscription that cannot reach Kafka

**Later**

- New schemas without a rollout, and a second language SDK, chosen by demand
- Other Kafka providers and schema formats
- Shared deployment template, autoscaling on a live cluster and simpler replay tools

The [roadmap](docs/project/ROADMAP.md) has the details and what comes before version 1.0. New features must meet the [rules for additions](docs/design/ARCHITECTURE.md#direction).

## Can you trust it?

You can check most of it yourself.

- **Everything is open.** The code, the tests, the results and the release process are in this repository.
- **Tested with failures.** Two sidecars handled five million events [overnight](docs/evidence/overnight.md) while brokers, sidecars and applications were stopped 429 times. No event was lost or out of order within its key.
- **No hidden traffic.** The sidecar connects only to the Kafka, Schema Registry and trace collector that you configure. The SDK connects only to the sidecar.
- **Regular scans.** Every code change is checked for known vulnerabilities, and the released image is scanned again [every week](docs/evidence/vulnerability-scans.md).
- **Rebuilds.** From version 0.1.0-alpha.2, anyone can [rebuild the SDK](docs/operations/RELEASING.md#rebuild-a-release) and get identical files. We [did that for 0.1.0-alpha.2](docs/evidence/reproducible-builds.md#published-010-alpha2), including the sidecar. For 0.1.0-alpha.1 [the contents match a rebuild](docs/evidence/reproducible-builds.md#published-010-alpha1), but the timestamps do not.
- **Not there yet.** The SDK is signed, but the sidecar image is not. Nobody outside the project has reviewed the security of Pillion.

## Install

Use the same version of both parts.

**The Kotlin SDK** is on Maven Central. It needs JDK 21.

```kotlin
dependencies {
    implementation("io.github.trydalv:pillion-kotlin:0.1.0-alpha.5")
}
```

**The sidecar image** is on GitHub's container registry. It runs on Linux, on x86-64 and ARM processors. Docker picks the right one.

```bash
docker pull ghcr.io/trydalv/pillion:0.1.0-alpha.5
```

The sidecar needs a configuration that names your topics, consumer groups and schemas. Start from the [Kubernetes template](deployment/confluent/README.md) and pin the image by the digest in the [release notes](https://github.com/trydalv/Pillion/releases/tag/v0.1.0-alpha.5).

## Try it

The [orders example](examples/orders/README.md) publishes three events and handles them. One command starts Kafka and Pillion in Docker, and the application runs in your editor. It also shows what happens when a handler fails and when Kafka is gone.

Continue with the [Kotlin quick start](sdk/README.md) or the [engine guide](engine/README.md).

## Autoscaling

**A template, not yet tried on a live cluster.** It is optional and off by default.

**Why it is included.** A consumer can fall far behind while its CPU stays low, for example when handlers wait on a database. CPU-based scaling misses that. Lag, the number of events waiting in Kafka, shows it directly.

**When it kicks in.** KEDA is a separate Kubernetes add-on. It checks the consumer group's lag and changes the number of pods, each with your application and its own sidecar. The [example settings](deployment/scaled/lag.yaml) do the following:

| Situation | What happens |
| --- | --- |
| Normal traffic | Two pods run at all times. It does not scale to zero. |
| More than about 20,000 waiting events per pod | Pods are added, up to 12. With two pods, that is roughly 40,000 events in total. |
| Backlog clears | After five minutes of lower demand, one pod is removed per minute. |
| Lag cannot be read | After three failed checks, it falls back to two pods. |

The numbers are starting points to tune. Kafka gives each partition to one pod at a time, so pods beyond the partition count add nothing, and one busy partition cannot be split. New pods also need time to start, so very short bursts can pass before they help.

Read the [setup and rollback guide](deployment/scaled/README.md) and the [scaling plan](docs/design/SCALING.md).

## Alternatives

A sidecar costs memory in every pod, adds a local network hop and gives you another process to roll out. Another tool may suit you better.

| Option | Choose it when, and how it differs |
| --- | --- |
| **Native Kafka client** | You need the highest throughput or full control, and your teams know Kafka.<br>No extra process. Each application owns commits, retries and shutdown. In [our benchmarks](docs/evidence/larger-deliveries.md) Pillion reaches 99% of its rate when handlers do 5 ms of work, but only about a third when they do nothing. |
| **Shared in-house library** | Nearly all services use one language.<br>Simpler to run. Every application must upgrade, and each language needs its own implementation. |
| **[Dapr](https://docs.dapr.io/developing-applications/building-blocks/pubsub/pubsub-overview/)** | You want one API across many brokers, plus state, secrets and workflows.<br>A broader runtime with a [Kafka component](https://docs.dapr.io/reference/components-reference/supported-pubsub/setup-apache-kafka/) that supports Avro. Check its [handling of exhausted retries](https://github.com/dapr/components-contrib/pull/4592). This project stops delivery instead. |
| **[Kafka share consumers](https://kafka.apache.org/42/getting-started/upgrade/)** | You want queue-style processing with per-record acknowledgement and do not need order.<br>Built into Kafka and production-ready from 4.2. Record order is given up. |
| **[Confluent REST Proxy](https://docs.confluent.io/platform/current/kafka-rest/index.html)** | You need HTTP access, for example for occasional producers.<br>A shared service. Consumer instances are tied to one proxy instance. |
| **[Confluent Parallel Consumer](https://github.com/confluentinc/parallel-consumer)** | You run on the JVM and want order per key without another process.<br>A Java library. Its repository states that it is no longer maintained and links to an active fork. |

This project fits best when several teams or languages share Kafka, order matters and a platform team wants to own the Kafka behavior. Comparison checked on 30 December 2026. Check each project's current documentation before deciding.

## Take part

Pillion is free and open source under the [Apache 2.0 license](LICENSE). There is no paid version, and none is planned. Every team that uses Kafka meets the same hard questions, and good answers should be shared.

You can help without writing code:

- **Try it**, and [tell us](https://github.com/trydalv/Pillion/issues) what was unclear, missing or broken.
- **Describe a problem** you have with Kafka, even if Pillion does not solve it yet.
- **Check our numbers.** Anyone can [repeat the benchmarks](bench/perf/README.md). Other results are welcome, especially worse ones.

Code and documentation are welcome too. There is no contributor guide yet, so please open an issue before you start on anything larger than a small fix.

## Documentation

| If you need to… | Read |
| --- | --- |
| Pick up implementation | [Agent handoff](AGENTS.md) and [roadmap](docs/project/ROADMAP.md) |
| Choose or upgrade a library | [Dependency policy and approved components](docs/project/DEPENDENCIES.md) |
| Understand decisions, scope and failure handling | [Architecture](docs/design/ARCHITECTURE.md) |
| Implement the gRPC, Kotlin and Avro contracts | [Protocol](docs/design/PROTOCOL.md) |
| Scale a worker group and evaluate KEDA | [Scaling plan](docs/design/SCALING.md) and [Docker group test](bench/README.md#consumer-group-scaling) |
| Integrate Kubernetes, Argo CD and Confluent Cloud | [Wiring template](deployment/confluent/README.md) and [Operations](docs/operations/OPERATIONS.md) |
| Test it in your own environment before a pilot | [Tests at work](docs/operations/WORK-TESTS.md) |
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
| `bench/` | Benchmarks, load tests and the [test application](bench/pilot/README.md) |
| `docs/` | Design, operations, project plans and evidence |
| `tools/` | Dependency checks, vulnerability scans and release scripts |

## License

[Apache License 2.0](LICENSE)

If you share your own version of Pillion, pass on the credits in [NOTICE](NOTICE) with it.

Apache Kafka is a trademark of the Apache Software Foundation. Pillion is an independent project and is not affiliated with or endorsed by the foundation.
