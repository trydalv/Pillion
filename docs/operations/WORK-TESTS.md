# Testing Pillion at work

[Documentation](../README.md) · [Kubernetes template](../../deployment/confluent/README.md) · [Error messages](../../sdk/README.md#when-a-subscription-cannot-run) · [Milestones](../project/MILESTONES.md#planned-work-environment-checks-from-january-2027)

This guide tests Pillion in a local Kubernetes cluster on a Mac, connected to a development cluster in Confluent Cloud. It covers what the tests in this repository cannot: real sign-in, a real network, real schemas and Kubernetes itself. It also works with a shared Kubernetes cluster.

Every test has a number, so you can say "C4 failed" and everyone knows what that means. **Must** marks the tests that have to pass before a pilot. The others tell you how well it works.

| Part | What it answers | Time, roughly |
| --- | --- | --- |
| [Prepare](#prepare) | Is everything there? | Depends on who grants access |
| [A. Work computer](#a-work-computer) | Do the repository's own tests pass here? | Half a day, mostly waiting |
| [B. Connection](#b-connection) | Can it sign in and find everything? | 1 to 2 hours |
| [C. Correct results](#c-correct-results) | Does every event arrive, in the right order? | Half a day |
| [D. Failures](#d-failures) | What happens when something breaks? | Half a day |
| [E. Speed and memory](#e-speed-and-memory) | What does it cost compared with a native client? | Half a day |
| [F. Operation](#f-operation) | Can you see problems, upgrade and go back with Argo CD? | Half a day |
| [G. A real topic](#g-a-real-topic) | Does it read what your applications write today? | 1 to 2 hours |

If you have only one day, do B, C1 to C4, D1, D2 and G1.

## Rules

- **Only non-production.** Use topics and consumer groups made for this test.
- **Only made-up data**, except in part G. Part G reads a real topic and changes nothing outside its own consumer group.
- **Never use the consumer group of a real application.** Pillion would take partitions away from it.
- **Never put credentials in Git, in a chat or in the configuration file.** They belong in Kubernetes Secrets.
- **This repository is public.** Bring back numbers, versions and error texts. Leave out the names of topics, groups, hosts and people, and the contents of events.

**Stop and find out why** if an event is missing, events of a key arrive in the wrong order, credentials or event contents show up in a log, or another application is affected.

## Prepare

### What this setup can show

| | On the Mac | Still to check in a shared cluster |
| --- | --- | --- |
| Sign-in, schemas, permissions | Yes, against Confluent Cloud | |
| Correct results, crashes, restarts | Yes | |
| Loss of connection | Yes | |
| Argo CD, metrics and alerts | Yes, with a local Argo CD and Prometheus | That alerts reach the people on call |
| Speed and memory | Compared with a native client on the same Mac | The real numbers, because the Mac is farther from Kafka than a cluster in the cloud |
| Rules for images, pods and networks | No | Yes |

So this is enough to decide whether Pillion is worth a pilot. Before the pilot itself, repeat the [short list for the shared cluster](#before-a-pilot-in-a-shared-cluster).

### Ask for

- [ ] In the development cluster, two topics with the same settings as a normal topic of yours: `pillion-test` with 6 partitions, and `pillion-test-quarantine` with 1
- [ ] A Kafka account that can read and write these two topics and use consumer groups that begin with `pillion-test`
- [ ] A second Kafka account without access to them, for B3
- [ ] For part G, a third one that can only read the topic you choose and use two new consumer groups
- [ ] A Schema Registry account that can read the schemas. Registering them can be somebody else's job.
- [ ] Permission to connect to Confluent Cloud from your Mac. Some companies allow only certain networks.
- [ ] Somebody who can answer questions about Confluent Cloud that day

These names are examples. Follow your own naming rules.

### Set up the Mac

1. Install Docker with at least 8 GB of memory for it, Git, `kubectl` and [PowerShell](https://learn.microsoft.com/powershell/scripting/install/installing-powershell-on-macos). The test scripts need PowerShell, also on a Mac.
2. Start a local cluster with Kubernetes 1.29 or later, because Pillion is a [native sidecar](https://kubernetes.io/docs/concepts/workloads/pods/sidecar-containers/). Make a namespace called `pillion-test`.
3. Install Argo CD and Prometheus in the cluster, for part F. Parts B to E work without them.
4. Get the sidecar image, as described below.
5. Create the two Kubernetes Secrets from the [template](../../deployment/confluent/README.md#replace-at-work) with `kubectl create secret`, and keep them out of Git and Argo CD. Use `--from-file`, so that the values do not end up in your shell history.

Use `0.1.0-alpha.6` or later for both the SDK and the sidecar, and use the published image by its digest. It runs on Macs with an Apple chip and with an Intel chip. Older versions do not have the [readiness check](OPERATIONS.md#what-readiness-proves), and [reconnect more slowly](../evidence/reconnecting.md).

### The test application

Parts B to G use the [test application](../../bench/pilot/README.md). It publishes numbered events, consumes them through Pillion and through a native client, and compares everything in a report. Its page has the commands to build it, start it and use it, and it explains [what `RESULT OK` means](../../bench/pilot/README.md#use-it). Build it with the released SDK. In the tables below, `/publish`, `/handler` and `/report` are its commands.

**Rehearse first.** It can run in your local cluster with its own small Kafka, without any account. Do C1, D1 and D3 that way before you connect to Confluent Cloud. If something fails later, you know that the applications and the cluster work.

## A. Work computer

No Kafka account is needed for this part. Everything runs against Kafka in Docker and is removed afterwards. Start PowerShell with `pwsh`, and run the commands from the root of the repository, one at a time.

They work on Windows too. Make a new copy with `git clone` there. In a copy from before January 2027, Git for Windows may have changed the line endings, and the shell scripts then fail inside the containers.

| | Do | Passes when |
| --- | --- | --- |
| **A1**<br>**Must** | `./engine/test.ps1` | It ends without an error. |
| **A2**<br>**Must** | `./sdk/test.ps1` | It ends without an error, and `M4_SDK_OK` appears. |
| **A3**<br>**Must** | `./engine/recovery.ps1` | It ends without an error. It kills a broker, the application and the sidecar. |
| **A4**<br>**Must** | `./deployment/confluent/check.ps1` | `M5_TEMPLATE_OK` appears. |
| **A5** | `./bench/perf/load.ps1 -Runs 1`, with nothing else running. It takes about 20 minutes, plus the time to build. | It ends without an error. Compare with the [earlier results](../evidence/coordinator-loss.md#results-with-both-changes). |

If the computer refuses to run the scripts, or a download fails, a company rule is the usual cause. Ask whoever runs your computers instead of working around it. Note which address was refused, because that list is useful to others. The error `certificate signed by unknown authority` means that the company's network checks the traffic with its own certificate, which the build inside Docker does not know. The easiest way around it is a network without that check, if you are allowed to use one.

## B. Connection

Fill in the [files of the test application](../../bench/pilot/README.md#start-it) for Confluent Cloud, and look at the result of `kubectl kustomize` before you apply anything. Run the [preflight job](../../deployment/confluent/preflight/job.yaml) with the same `sidecar.json` first. It signs in and looks for the topics and schemas. It reads and writes no events.

| | Do | Passes when |
| --- | --- | --- |
| **B1**<br>**Must** | Run the preflight job with the right settings. | The log says `registry pins and broker connectivity verified`. |
| **B2**<br>**Must** | Run it with a wrong Kafka secret. | It fails with `Kafka does not accept the credentials`. The secret is not in the log. |
| **B3**<br>**Must** | Run it with the account that has no access. | It fails and names the topics that cannot be used. |
| **B4**<br>**Must** | Change one character in a schema's `SHA256`. | It fails before it connects to Kafka. |
| **B5**<br>**Must** | Start `pilot-consumer` with `MissingOffset` set to `stop` and a new consumer group. | Its subscription stops with `the group has no saved position`. |
| **B6**<br>**Must** | Set it to `earliest`, and use `/publish?count=10`. | All 10 are `PUBLISHED` and arrive once. |

The preflight job cannot tell whether the account may use the consumer group or write to the topic. B6 is the first test of that. Ten events do not exercise all six partitions. For the default keyed producer also run `/publish?count=15&keys=1000` to include `key-14`. Inspect the actual saved group offsets for every partition. Continue with `earliest` until all six have positions. Only then switch `MissingOffset` to `stop`, restart and confirm the group resumes.

## C. Correct results

| | Do | Passes when |
| --- | --- | --- |
| **C1**<br>**Must** | `/publish?count=100000&rate=500&keys=1000`, with order per key. It takes about four minutes. | `/report` ends with `RESULT OK` and nothing after it. There are no repeats, because nothing was restarted. |
| **C2**<br>**Must** | Repeat C1 with strict order. Set `ORDERING` and `Ordering` to `partition`. | The same. `Out of order within a partition` is 0 for both readers. |
| **C3**<br>**Must** | Look at the lines for the reader `native` in the same report. Then read a few events with your usual Java or Kotlin consumer and Avro deserializer. | The native client read every event, with the right contents. So does yours. |
| **C4**<br>**Must** | Publish 10,000 events with `pilot-native`. | Pillion reads all of them with the right contents. `Keys in more than one partition` is 0. |
| **C5**<br>**Must** | Publish once with `version=1` and once with `version=2`. | Old and new events are both read. |
| **C6**<br>**Must** | Remove version 2 from `sidecar.json` and set `VERSIONS=1` for `pilot-consumer`. Publish with `version=2` from `pilot-native`. Then put version 2 back. | The subscription stops and names the schema ID. After the restart it continues with that event, and nothing is missing. |
| **C7** | Publish with `count=1&size=1000000`, and then with `count=1&size=1100000`. | Check each `/report?run=ID` separately. The first is `PUBLISHED` and arrives intact at both readers. The second is `REJECTED EVENT_TOO_LARGE` and arrives at neither. |
| **C8** | Publish with `count=100&tombstones=true`. These events have a key and no value. | All arrive. |

C4 shows that Pillion and the Java client choose the same partition for a key. A client in another language, or one with a partitioner of its own, can choose differently. Then it must not write to the same topic as Pillion when order matters. To find out, publish an event with the key `key-1` to another topic with 6 partitions, and compare.

C6 stops every reader that does not know version 2 until you put it back.

## D. Failures

Start `/publish?count=0&rate=200` and let it run the whole time, with order per key. After each test, use `/stop`, wait until everything has arrived, and read the report. It should end with `RESULT OK`, and can add that Kafka never confirmed some events.

In every test here, **an event may come twice, but none may go missing** and no key may end up in the wrong order. When an event comes again, those after it with the same key can come again too. The report judges the order by the first time each event arrives.

| | Do | Passes when |
| --- | --- | --- |
| **D1**<br>**Must** | Delete the pod of `pilot-consumer` normally, with `kubectl delete pod`. Then do the same with `pilot-publisher`, and start publishing again. | It ends within the 60 seconds it has. The new pod continues. |
| **D2**<br>**Must** | Delete the pod of `pilot-consumer` with `--grace-period=0 --force`. | The new pod continues, usually within a minute. |
| **D3**<br>**Must** | `/handler?fail=5000` before event 5000 comes, and `/handler` after a few minutes. | The application ends with `HandlerFailed` and is started again, over and over. The sidecar's log has `handler_failed` and `record_blocked`. After the repair everything arrives, event 5000 included. |
| **D4**<br>**Must** | Cut the connection to Kafka for 10 seconds. | Everything continues without a restart. |
| **D5**<br>**Must** | Cut it for 2 minutes. | Some receipts are `UNKNOWN`. None that says `PUBLISHED` is missing. It continues without help when the connection is back. |
| **D6**<br>**Must** | Scale `pilot-consumer` to two pods, then three, then two again. | The partitions move, and every key stays in order. |
| **D7** | Set `OnFailure` to `wait` and repeat D3, but repair the handler without a restart. | It tries again every 30 seconds, and continues after the repair. |
| **D8** | Set order to `none`, set `QuarantineTopic` to `pillion-test-quarantine`, POST `/handler?reject=500` and publish 1,000 events. Save the run ID. | `/report?run=ID` ends with `RESULT CHECK` and only event 500 is missing from both readers. Independently check its quarantine envelope, source position and rejection reason. Reset with an empty `POST /handler`. Verify a new run by its own ID. The global report retains the earlier failure. |
| **D9** | Take away the account's right to read the topic while it runs. | The log has `subscription_stopped` with a clear reason. |
| **D10** | Leave it running overnight, with at most 200 events per second. | The next morning nothing is missing, and the memory has not kept growing. |

For D4 and D5, turn off the Mac's network. That also cuts connections that are already open, which a network policy does not always do. The application and the sidecar still reach each other.

For D10 record memory separately for the 512 MiB sidecar and the 1 GiB pilot during ingestion and report construction. At 200 events per second for eight hours the report covers 5,760,000 events. Record restarts, peak memory, JVM heap, report duration, journal size and lag. Use the run ID to exclude deliberate failures.

Keep the Mac awake for D10, for example with `caffeinate -s` while it is plugged in. If it sleeps, the events stop and the test says nothing.

You cannot stop a broker in Confluent Cloud. D4, D5 and the [local broker tests](../evidence/coordinator-loss.md) cover that case as well as possible. Confluent also restarts brokers during its own updates, so D10 may include one.

## E. Speed and memory

Compare the two readers in the report. `pilot-native` does the same work with an ordinary Kafka client, in the same cluster. Without it, a number says more about your network than about Pillion. To compare one at a time, scale the other to 0. Until that one has caught up, the report ends with `RESULT CHECK`, but its numbers are right. Run each test three times and change which client goes first. Close other heavy programs, and keep the Mac plugged in.

| | Do | Write down |
| --- | --- | --- |
| **E1** | Publish at your normal rate for 10 minutes. | From the report: the time from publishing to processed. From `kubectl top pod --containers`, which needs the metrics server, or from Prometheus: CPU and highest memory of the application and the sidecar. |
| **E2** | The same at three times your normal rate. | The same |
| **E3** | Scale both consumers to 0, publish 200,000 events and use `/handler?delayMs=5`. Then start one consumer, and the other when it has finished. | The rate of each reader in the report |
| **E4**<br>**Must** | Repeat E3 with `size` set to the largest events you have at work. Use fewer events if they are large. | The sidecar's highest memory. It must not be restarted for lack of memory. |
| **E5** | `/publish?count=500000` without a rate, first from `pilot-publisher` and then from `pilot-native`. | The rate of each run in the report |

What to expect from our [tests on one machine](../evidence/benchmark-comparison.md):

- **Time per event:** between 1 and 5 ms more than the native client. The way to Confluent Cloud comes on top for both.
- **CPU:** [two to three times as much](../evidence/even-traffic.md#processor-use) for the application and the sidecar together.
- **Catching up** with 5 ms of work per event: close to the native client in any order, and a little slower with order per key.
- **Memory:** 311 MiB at most in the sidecar, and 395 MiB with [32 publishers of very large events](../evidence/many-publishers.md). The template allows 512 MiB.

Large differences from this are worth reporting, in both directions.

## F. Operation

| | Do | Passes when |
| --- | --- | --- |
| **F1**<br>**Must** | Collect the [metrics](../../deployment/observability/README.md) with the [settings below](#prometheus-in-the-same-cluster). | Prometheus shows `sidecar_streams` for each pod, with its namespace, workload and pod name. |
| **F2**<br>**Must** | Load the [alert rules](../../deployment/observability/rules.yaml) and repeat D3. | `SidecarSubscriptionBlocked` fires in Prometheus. It ends after the repair, once the subscription has read its topic for a minute. `SidecarSubscriptionNotOpen` fires for `pilot-publisher` all the time, because it has the same configuration as the consumer but only publishes. Silence it for that workload. |
| **F3**<br>**Must** | Search all logs of the sidecar for `key-`, `ordinary text` and the Kafka secret. | Nothing is found. |
| **F4**<br>**Must** | Deploy with Argo CD from a private Git repository. Then change the configuration in Git while events flow. | Argo CD shows the worker as healthy and in sync. Nothing is missing, and every key is in order. |
| **F5**<br>**Must** | Go back to the previous version in Git while events flow. | The same. Keep the consumer group, and never reset its position. |
| **F6**<br>**Must** | Replace the Kafka credentials: add the new ones, roll out, then remove the old ones. | Nothing stops. |
| **F7** | Let somebody who does not know Pillion solve D3 with only the [operations guide](OPERATIONS.md#diagnostics-and-response). | They can. Write down where they got stuck. |
| **F8** | Stop Prometheus for five minutes while events flow. | The events are not affected. |

Start from the [Argo CD example](../../deployment/confluent/application.example.yaml). Put only the manifests in the private repository, never the Secrets. [Autoscaling](../../deployment/scaled/README.md) can wait until after the first pilot.

### Prometheus in the same cluster

Set `"MetricsListen":"0.0.0.0:9464"` in the sidecar configuration. On the `pillion` container, add `ports: [{name: metrics, containerPort: 9464}]`. Then give Prometheus this job:

```yaml
scrape_configs:
  - job_name: pillion
    scrape_interval: 15s
    kubernetes_sd_configs:
      - role: pod
        namespaces: {names: [pillion-test]}
    relabel_configs:
      - {source_labels: [__meta_kubernetes_pod_container_port_name], regex: metrics, action: keep}
      - {source_labels: [__meta_kubernetes_namespace], target_label: namespace}
      - {source_labels: [__meta_kubernetes_pod_name], target_label: pod}
      - {source_labels: [__meta_kubernetes_pod_label_app_kubernetes_io_name], target_label: workload}
```

Prometheus needs permission to list the pods in that namespace. The usual installations have it. If yours uses the Prometheus Operator, add the job under `additionalScrapeConfigs`.

## G. A real topic

Ask the topic's owner first. Use the test application as described in [read a real topic](../../bench/pilot/README.md#read-a-real-topic). It saves only fingerprints of the events, never their contents. Use new consumer groups, and an account that cannot write. Do not configure a publisher or a quarantine topic.

Before you name the real topic, try `curl -i -X POST localhost:8080/publish` with both readers. They must answer `404`.

Choose a topic with at most two million events. With `earliest`, both readers read everything that it still holds.

| | Do | Passes when |
| --- | --- | --- |
| **G1**<br>**Must** | List every schema version that the topic contains, configure them and read the whole topic. | It reaches the end without stopping. Require an exact final line of `RESULT OK`. A qualified result needs another check. |
| **G2**<br>**Must** | Use a fresh comparison and groups. Record each partition's start and the native report's exclusive cutoff. Compare distinct native positions to an independent read-committed scan of those bounds. | Explain any gaps from compaction or transactions. Compare group progress at the same cutoff. Unique identities and attempts cannot prove physical delivery. If per-position evidence for Pillion is unavailable record G2 as unverified, even when G1 passes. |
| **G3** | Write down the typical and the largest event size, and events per second at a busy time. | Nothing is over 1 MiB. The sidecar's memory stays below its limit. |

If G1 stops at an unknown schema, that is the intended behavior. Add the version and go on. Topics with JSON, Protobuf or Avro schemas that refer to other schemas do not work yet.

## When something fails

1. Write down the test's number, the time and the version or image digest.
2. Save the sidecar's log from five minutes before to five minutes after. Save the application's exception too.
3. Look for `subscription_stopped`, `handler_failed`, `consumer_lost` and `publish_refused`, and compare them with the [failure table](RECOVERY.md#failure-handling).
4. Save the configuration without hosts and names.
5. Run the test once more. "Fails every time" and "failed one time in five" are different problems.

Remove names and contents before anything leaves work. Then open an [issue](https://github.com/trydalv/Pillion/issues), or start a session in this repository with the test's number and what you saw.

## Results

Copy this and fill it in.

```text
Date:
Pillion version and image digest:
Mac (chip and memory), and memory for Docker:
Kubernetes version:
Confluent Cloud cluster type and region:
Partitions, and normal events per second:

Test  Result (passed, failed, skipped)  Notes
A1
A2
B1

E tests               Native client    Pillion
Time, typical (ms)
Time, 99% (ms)
CPU (cores)
Memory, highest (MiB)
Backlog (events/s)
```

## Before a pilot in a shared cluster

Repeat these there. They depend on that cluster's rules and network:

- **B1 and B6**, to check sign-in, permissions and the way to Confluent Cloud. Use the published image, or a copy of it in your own registry.
- **C1**, as a quick check of the whole path
- **D1 and D2**, because that cluster may stop pods differently
- **E1 and E4**, for real times and memory use
- **F2**, to see that an alert reaches the people on call
- **F4 and F5**, with your usual way to deploy

## Is it ready for a pilot?

Start one when all **Must** tests and the list above have passed, and somebody at work has agreed to these four points:

- It is an alpha, and the contract can still change.
- The handlers of the pilot service recognize repeated events.
- You know how to go back to the native client, and F5 worked.
- The service can be down for an hour without serious harm.

Begin with one service, one topic and one or two pods. Choose one that matters enough for you to notice a problem, and not so much that a problem hurts.

Afterwards, clean up: the pods, the Secrets, the test topics, the consumer groups and the Kafka accounts.
