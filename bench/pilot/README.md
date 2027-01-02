# Test application

[Testing Pillion at work](../../docs/operations/WORK-TESTS.md)

This application publishes numbered events, consumes them, misbehaves when you tell it to and compares everything at the end. The [work tests](../../docs/operations/WORK-TESTS.md) use it. It is not an example of good application code. The [SDK guide](../../sdk/README.md) is.

| Deployment | What it does |
| --- | --- |
| `pilot-publisher` | Publishes through Pillion |
| `pilot-consumer` | Consumes through Pillion |
| `pilot-native` | Consumes the same events with an ordinary Kafka client. It can also publish. |

Each one writes down what it does in a shared volume. A line is saved before the event counts as handled, so nothing is forgotten when a pod is killed. The volume is `ReadWriteOnce`, so in a cluster with several machines all pods have to run on the same one.

## Start it

First build the two images, from the root of the repository:

```bash
docker build -f deployment/confluent/Dockerfile -t pillion:local .
```

```bash
docker build -f sdk/Dockerfile --target pilot -t pillion-pilot:local .
```

The second image uses the SDK of your copy of this repository. To use a released SDK from Maven Central instead, add `--build-arg SDK_VERSION=0.1.0-alpha.6`.

With kind, also load them into the cluster:

```bash
kind load docker-image pillion:local pillion-pilot:local
```

**Rehearse without an account.** This starts everything in your cluster, including a small Kafka:

```bash
kubectl create namespace pillion-test
```

```bash
kubectl apply -k bench/pilot/k8s/local
```

**Use Confluent Cloud.** Copy `bench/pilot/k8s` to a private repository first, and never commit the copy with your names in it here. Then do this in `confluent/`:

1. Register [1.avsc](schemas/1.avsc) and then [2.avsc](schemas/2.avsc) as versions 1 and 2 of the subject `pillion-test-value`, with the commands below or your own tools. Do not change the files. The sidecar checks that the registry returns exactly this text.
2. Replace every name with `replace` in `sidecar.json`, `kustomization.yaml` and `credentials.yaml`. In `SCHEMA_IDS`, `1=100001` means that version 1 has the ID 100001 in the registry.
3. Create the two [Secrets](../../deployment/confluent/README.md#replace-at-work) in the namespace.
4. Build the pilot with the matching released SDK. For alpha 6 use `docker build -f sdk/Dockerfile --target pilot --build-arg SDK_VERSION=0.1.0-alpha.6 -t pillion-pilot:local .` from the project root. Publish it to your approved test registry following your usual process.
5. Set the overlay's two image digests and the pilot registry. Run `kubectl kustomize .` in the private overlay. Check both sidecars and all three applications for the expected digests. Stop if any placeholder or local tag remains. After deployment compare the actual pod image IDs with the selected builds.

The Confluent pilot keeps `-action=ready` for alpha.6. The local consumer overlay uses `-action=rollout` from current source. Use the [matching probe](../../docs/operations/OPERATIONS.md#what-readiness-proves) when changing images. The publisher opens no subscriptions.

These commands register a schema. Run them from `bench/pilot/schemas`, first for `1.avsc` and then for `2.avsc`, with your own address and key. `curl` asks for the secret, so it does not end up in your shell history. The answer contains the ID for `SCHEMA_IDS`.

```bash
jq -Rs '{schema: .}' 1.avsc > /tmp/schema.json
```

```bash
curl -u YOUR_REGISTRY_KEY -H 'Content-Type: application/vnd.schemaregistry.v1+json' --data @/tmp/schema.json https://YOUR_REGISTRY/subjects/pillion-test-value/versions
```

`MissingOffset` is `stop` there, so the first start ends with `the group has no saved position`. That is test B5. Set it to `earliest` for the first run.

**Let a script do it.** This builds the images, makes a cluster of its own with [kind](https://kind.sigs.k8s.io), starts with the last release, [upgrades and goes back](../../docs/evidence/sidecar-upgrades.md#with-every-change) while events flow, runs the most important failures, rolls out a version that never opens its subscription, reads everything again like a real topic and deletes the cluster. It takes a few minutes and ends with `REHEARSAL_OK`. The automatic checks run it for every change to the code.

The current rehearsal checks both images against two configurations with different `PollRecords` settings. It selects the matching probe on each change. It also points one replacement at an unreachable broker and checks that the application can open its stream while the old pod keeps working. These [new steps](../../docs/evidence/rollout-readiness.md) still need a kind run.

```bash
bench/pilot/rehearse.sh
```

## Use it

Open a connection to the publisher in a second terminal, and leave it open. Start it again if that pod was restarted.

```bash
kubectl -n pillion-test port-forward deployment/pilot-publisher 8080
```

| Do | Command |
| --- | --- |
| Publish 100,000 events at 500 per second, with 1,000 keys | `curl -X POST 'localhost:8080/publish?count=100000&rate=500&keys=1000'` |
| Publish until you stop it | `curl -X POST 'localhost:8080/publish?count=0&rate=200'` |
| Stop publishing | `curl -X POST localhost:8080/stop` |
| Compare everything | `curl localhost:8080/report` |
| Compare one run, by the name that `/publish` answered with | `curl 'localhost:8080/report?run=RUN'` |
| Let each handler take 5 ms | `curl -X POST 'localhost:8080/handler?delayMs=5'` |
| Let the handler fail for event 500 of every run | `curl -X POST 'localhost:8080/handler?fail=500'` |
| Let it reject event 500 | `curl -X POST 'localhost:8080/handler?reject=500'` |
| Behave normally again | `curl -X POST localhost:8080/handler` |

`/publish` also takes `size` for the length of the text in bytes, `version` for the schema version and `tombstones=true`. Without `rate` it publishes as fast as it can. The orders for handlers reach every pod within a second. To publish with the native client, open the connection to `deployment/pilot-native` instead.

Wait a few seconds after the last event before you ask for the report. Without `run` it covers every run since the files were last deleted. A `!` marks each line that is not right. The last line is `RESULT OK` only if

- every run has ended and sent as many events as you asked for
- every event that Kafka confirmed has reached **both** readers, with the right key and contents
- both readers have the same events, in the order that the publisher's `ORDERING` promises
- nothing was rejected, apart from events that you made too large

So it is never `RESULT OK` while only one of the readers runs. Repeats are counted, but they are not errors.

Use `/report` without a run filter to check overlapping publishers. The report orders events by the native partition and offset, then compares first observation times for each reader across ordered runs. It checks shared keys and, for partition order, shared partitions. Unordered runs are excluded. A filter checks only the selected run.

The pilot records the node name in synthetic reader journal filenames using `PILOT_NODE`. Keep each reader on a common clock throughout the test. Multiple nodes for one reader, ambiguous times, or missing reference offsets can make cross-run order inconclusive. This fails the report. Old journal files without node information are treated as separate clocks. Count-only comparisons are unchanged.

When something is interrupted, the answer to some events gets lost, and nobody knows whether Kafka has them. The last line is then `RESULT OK, but Kafka never confirmed 12 of 100000 events`. That is fine after you broke something, and worth a look when you did not.

To start over, wait until both readers have read everything, and delete the files. Otherwise old events turn up in the next report. The pods write new files when they start again.

```bash
kubectl -n pillion-test exec deployment/pilot-publisher -c application -- sh -c 'rm -f /data/*'
```

```bash
kubectl -n pillion-test rollout restart deployment
```

## Settings

They are in `kustomization.yaml`, unless the table says otherwise.

| Setting | Meaning |
| --- | --- |
| `ORDERING` | `key`, `partition` or `none`. Change `Ordering` in `sidecar.json` too. |
| `CONCURRENCY` | Events handled at once in each pod. The default is 64. |
| `VERSIONS` | The schema versions that the application knows, such as `1`. The default is all of them. |
| `COUNT_RUN` | Required in count-only mode. One shared comparison ID of 1 to 64 letters, digits, underscores or hyphens. Use a new ID with each new pair of groups. |
| `COUNT_ONLY` | `true` for a [real topic](#read-a-real-topic) |
| `CLIENT`, `CONSUME` | In `base/apps.yaml`: which client to use, and whether to consume |

If a subscription fails, the application ends and Kubernetes starts it again. Read the reason with `kubectl logs --previous`.

## Read a real topic

Use a copy of the `confluent` directory for this, with a new namespace, new consumer groups and one pod for each reader. Use a Kafka account that can read this topic and can write to none. Then nothing here can change it, whatever goes wrong.

1. Put the topic's schemas into a ConfigMap as `1.avsc`, `2.avsc` and so on, one for each version, exactly as the registry returns them. Mount it in `pilot-consumer` and `pilot-native`, and set `SCHEMAS` to the directory.
2. Set `COUNT_ONLY=true`, `COUNT_RUN` to the same fresh ID on both readers, `TOPIC` and `SCHEMA_IDS`. Set `WRITER` to the name in front of the version in `sidecar.json`, such as `orders` for `orders/1`.
3. In `sidecar.json`, set the topic, the group and the pins. Remove `Destinations`, and do not add a `QuarantineTopic`.
4. Set the publisher's replicas to 0. Ask the consumer for the report instead.
5. Start both readers at the same time. Kafka deletes or compacts old events in many topics, and a reader that starts later can miss some of them.

With `COUNT_ONLY` the application cannot publish. `/publish`, `/stop` and `/handler` do not exist, and answer `404`.

Count-only journals store fingerprints of the full identity and the key and value, plus the observation time. The native reader also saves partition and offset and uses Kafka topic metadata to reconstruct identities for records without headers. Allow topic description. Keep the same topic incarnation and comparison ID across a restart. Use a fresh comparison ID and fresh groups after replacement. Somebody who guesses the whole event can check the guess against the fingerprint, so delete the files when you are done.

Only an exact final line of `RESULT OK` certifies content parity. The newest native journal must show a cutoff for the whole topic. Use one native reader. A split assignment cannot certify completion. Delivery attempts, unique names and distinct native positions are separate counts. Repeated business IDs can hide distinct Kafka records. Verify physical coverage independently for G2. The order is not compared here. While new events arrive, one reader is always a little ahead, and the last line says how many events the other one still lacks. Ask again then. An event that only one of them has for more than ten seconds counts as missing. The report has room for about two million events.
