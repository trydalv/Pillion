# Roadmap

[Documentation](../README.md) · [Direction and rules for additions](../design/ARCHITECTURE.md#direction) · [History of the milestones](MILESTONES.md)

Written on 1 January 2027, after [a fresh look at the whole project](../evidence/fresh-look.md). These are plans without dates, not promises. The order matters more than the speed.

**Where Pillion is.** The core does what it promises on local Kafka and on a small Kubernetes cluster: nothing was lost in any test, order holds and it keeps up with a native client when handlers do real work. Six alphas are published. It has not been used by anyone outside the project, run against Confluent Cloud or handled a real workload.

**What it should be known for.** A receipt for every event you publish, order per key, a clear stop when something is wrong, and the same behavior in every service. Raw speed is not the goal. An easy start is.

## Done in alpha 3

- [x] **Stop in every case.** [Done](../evidence/unfinished-events.md). Count an event that is never finished in time, and one that cannot be moved to quarantine, as a failed attempt. After three, stop and say why. A subscription that makes progress must not stop, even if it is slow.
- [x] **Start faster on quiet topics.** [Done](../evidence/quiet-topics.md). Shorten the longest wait for new events from 5 seconds to 500 ms.
- [x] **Start from an editor.** [Done](../../engine/README.md#run-a-local-process). Let an application on a laptop reach a sidecar in Docker, only in `local` mode and only when asked for.
- [x] **A first hour that works.** [Done](../../examples/orders/README.md). One small example with the published image and SDK, one command to start Kafka and the sidecar, and no script from this repository.
- [x] **An image for ARM**, for Apple computers and ARM servers. Every code change runs the [example](../../examples/orders/README.md) on both processors.
- [x] **Say which version runs**, in the log and as a metric. [Done](../../deployment/observability/README.md#interpret-the-data)
- [x] **Name the event** in the error for one that is too large. [Done](../evidence/unfinished-events.md)

## Done in alpha 4

A second reviewer read the whole project. [Each finding, and what became of it](../evidence/second-opinion.md).

- [x] **Count every failure**, also one that comes shortly before the time limit. [Done](../evidence/unfinished-events.md#what-alpha-3-still-missed)
- [x] **Check the topics before the first event.** No handler works for a subscription that is about to stop.
- [x] **Refuse a setting that is there twice**, and name it.
- [x] **A test application that cannot pass by mistake** and cannot write to a real topic. [Done](../../bench/pilot/README.md)
- [x] **A first example that never waits for nothing.** [Done](../../examples/orders/README.md)

## Done in alpha 5

A [second round of review](../evidence/ASTRA-round-2.md) looked at what happens when several things fail at once. The [remaining checks](VERIFICATION.md#round-2-combined-failures) need an isolated staging cluster.

- [x] **Keep the last failure of an event**, also when Kafka does not confirm a write for another partition at that moment.
- [x] **Keep the other retry counts** when one of them changes, and stop when 1,000 are remembered.
- [x] **Check the signed SDK** before it is uploaded. [Done](../operations/RELEASING.md)

## Done in alpha 6

Subscriptions [recover or say so](../../README.md#subscriptions-that-recover-or-say-so), and every change is tested with an upgrade and the way back.

- [x] **An alert for a subscription that is not open**, because the schemas differ or because it does not come back after an upgrade. [Done](../evidence/alerts.md#a-subscription-that-does-not-come-back)
- [x] **A rollout that stops by itself** when a new pod does not open its subscription. [Done](../evidence/worker-readiness.md#on-kubernetes), and the [rehearsal](../../bench/pilot/rehearse.sh) repeats it for every change to the code.
- [x] **One function for a whole worker** in the SDK, with an orderly stop and an exit code. [Done](../evidence/worker-readiness.md)
- [x] **Reconnect sooner** after a long interruption, and also after a sidecar that was killed. [Done](../evidence/reconnecting.md)
- [x] **Upgrade and go back with every change.** The rehearsal does it [while events flow](../evidence/sidecar-upgrades.md#with-every-change), from the last release to the new version and back. We also wrote down [which versions work together](../operations/OPERATIONS.md#which-versions-work-together). The tests F4 to F6 at work come next. [The whole proposal](../design/SIDECAR-UPGRADES.md)

## Next up

The [hardening plan](HARDENING.md) follows the [local checks on 2 January 2027](../evidence/hardening-baseline.md). Keep one sidecar per pod. Replace the whole worker through Git.

- [x] Cover batch shutdown, worker logging and order across overlapping runs with [local regression tests](../evidence/hardening-local.md). Repeat with Linux signals and the packaged SDK before release.
- [x] [Compare rendered configurations offline](../../engine/README.md#compare-configurations-offline) and flag moves even when both files pass validation. [Local checks](../evidence/hardening-local.md).
- [x] Test [consumer rollout readiness](../evidence/rollout-readiness.md) with a silent broker, a shared outage and two workers sharing one quiet partition. Verify four local binary and file combinations.
- [ ] Repeat with the actual release images and their matching probes. Check version-specific defaults before promotion.
- [ ] Run the extended [Kubernetes rehearsal](../../bench/pilot/rehearse.sh) and verify the working pod stays available while the candidate cannot reach Kafka.
- [ ] Keep the last working release available through a long repair and prove it can restart on a fresh node after rollback.

## A first pilot

- [ ] The [tests at work](../operations/WORK-TESTS.md), on a Mac and against Confluent Cloud. What they show decides the order of the rest.
- [ ] **Schemas without copying fingerprints by hand.** A command that reads the registry and writes that part of the configuration.
- [ ] **Generated Avro classes** as handler types, without writing a mapping.
- [ ] **Help with the first application:** a way to test handlers without Kafka, and a guide for moving a running consumer over and back.
- [ ] **Waiting events per partition** as a metric.
- [ ] **An alert while Kafka cannot be reached.** Only the log says so.
- [ ] **Slow handlers.** A time limit per event instead of one for up to 500 events together.
- [ ] **Newer platforms:** Kafka 4 in the regular checks, and the SDK for Java 17.
- [ ] **Another pair of eyes.** Somebody who did not build Pillion follows the guide alone, and somebody reads the delivery code.

## Later

- [ ] **New schemas without a rollout.** Today an unknown one stops the subscription.
- [ ] **A second language.** "The same behavior in every language" is a promise until a second SDK passes the same tests.
- [ ] Use from plain Java, without Kotlin coroutines
- [ ] Other schema formats, and sign-in methods other than the API keys of Confluent Cloud
- [ ] Faster publishing, if a pilot needs it
- [ ] Revisit [settings without a restart](../design/SIDECAR-UPGRADES.md#not-now) only if a pilot shows a recurring cost after hardening.
- [ ] A shared deployment template, [autoscaling](../design/SCALING.md) on a live cluster and simpler tools for replay

## Before version 1.0

Version 1.0 means that the contract no longer changes in ways that break an application. All of this comes first:

- a pilot with real users over several weeks, with its results published
- a second SDK that passes the same tests, because it is the best check of the contract
- a security review by somebody outside the project
- signed images, a private way to report security problems and a contributor guide
- a written promise about which versions of the SDK and the sidecar work together
- more than one person who can release and repair it

## Keep an eye on

- **Kafka's own queues.** [Share consumers](../../README.md#alternatives) confirm each event without order. Confluent has named order per key as a [possible next step](https://www.confluent.io/blog/kafka-queue-semantics-share-consumer-ga/). If it comes, Pillion should use it rather than compete with it.
- **Our own size.** Each new option has to be tested with all the others. Saying no keeps the core dependable.
