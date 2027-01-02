# Go delivery engine

The engine uses the [v1 contract](../docs/design/PROTOCOL.md). Select an explicit Mode. The local configuration uses plaintext Kafka and a synthetic transfer catalog for isolated development. The [Confluent Cloud template](../deployment/confluent/README.md) uses TLS, mounted credentials and pinned registry lookups. Production qualification remains open.

## Consumer rollout check

Use `-action=probe` for startup and `-action=rollout` for consumer readiness in current source. The latter requires a successful topic check and group join on every current subscription. Use `-action=ready` to check open streams alone or when restoring alpha.6. Publisher-only workloads need separate write verification. See [probe selection and limits](../docs/operations/OPERATIONS.md#what-readiness-proves).

## Compare configurations offline

Build the current source and pass two rendered JSON files, current first. From the repository root in PowerShell, for example,

```powershell
go -C engine build -o build/sidecar.exe .
./engine/build/sidecar.exe -action=compare engine/local.json engine/local.json
```

The same invocation in a Linux image uses `/sidecar -action=compare current.json proposed.json`. Add `-require-cloud` before the paths to require Confluent mode on both sides. This action is new since alpha.6. It reads up to 4 MiB per file and uses the engine validator. It needs no mounted credentials, registry or broker.

| Result | How to act |
| --- | --- |
| `UNCHANGED` | No effective difference under this build's rules. |
| `TUNING` | Review poll size and page time against memory and handler cost. |
| `REVIEW` | Hold for operator review. For a changed broker address verify the cluster ID independently. A different cluster requires migration. |
| `MIGRATION` | Stop ordinary rollout. Check the [migration procedure](../docs/operations/MIGRATIONS.md). A removal or rename also stops rollout. |
| `INVALID` | Check each file privately with `-action=check`. Check paths, size and mode too. |

Only `UNCHANGED` and `TUNING` exit successfully. This is a local convention pending CI review. The strictest finding wins even when output stops after 64 details. Binding numbers start at one in the sorted union of logical names for that section across both files. This keeps arbitrary names, addresses and values out of the output. For example, `Subscriptions[2].Group` in the local fixture means `ledger`, after `analytics`.

The comparison uses one build's defaults. Check all four [image and file pairs](../docs/project/HARDENING.md#2-compare-configurations-before-deployment) separately and hold for review if defaults differ or are unknown. The command cannot establish access, cluster identity, reader compatibility or rollout safety. The comparator shares the consumer's `MissingOffset` rule. Omission means `earliest` locally and `stop` in Confluent mode.

## Run the Kafka test

From the root of the project in PowerShell with Docker Desktop running Linux containers, run

```powershell
.\engine\test.ps1
```

The script builds the Go binary, runs vet and tests with race detection, and uses a uniquely named Compose project. It starts only Kafka and the test runner, creates two single-partition fixture topics, and tears down that project's containers and volumes on exit. There are no published ports. Inspect `engine/build/test.log` for `M3_KAFKA_OK`, `TXN_OK` and passing Go tests. The M1 Compose file supplies the broker definition. No M1 volumes, application data or real credentials are used.

The [transaction test](../docs/evidence/transactions.md) uses a separate topic. Every engine subscription requests committed reads. An open transaction holds back later records on the same partition until commit or abort. The uncommitted test reader verifies that those records exist during the hold. Look for `INPUT_BLOCK_OK` to confirm an unknown writer held the group position across two subscription opens.

The delivery test publishes 500 small events. It cancels a stream, drains a batch with a gap and checks the next committed position through replay. A separate ordered subscription retries the first record before processing the rest. Finally, a third group stalls after one delivery while the publisher adds 16,384 events with 2 KiB header values. A second server instance opens the same group and must reconcile every ID after the first stream disconnects. The test uses a 15-second page budget. The local sample uses 10 seconds.

With Go installed, run `go test -count=1 ./internal/delivery` from this directory for the dependency-free scheduling tests. Run `go test -race ./...` on a supported host with module access for the other unit tests. The broker test is opt-in. Set `M3_KAFKA=1` only in the disposable setup.

## Run a local process

Run `go run . local.json` from this directory with a reachable development broker and a pre-provisioned topic. The [sample](local.json) uses Docker DNS `kafka:29092`. For a host process provide a separate config with the actual host-accessible broker listener. The process binds to the configured loopback IP, so clients must share its network namespace. To reach a sidecar in Docker from your computer, see `OpenToNetwork`. Send a logical binding and catalog in the first frame, then wait for opened.

| Setting | Meaning |
| --- | --- |
| Mode | local for this sample, confluent for the cloud template |
| Listen | Literal loopback address and port for gRPC |
| OpenToNetwork | Only with Mode local. `true` allows any IP address in Listen, such as `0.0.0.0:7000`, so that an application on your computer can reach the sidecar in Docker. There is no sign-in, so publish the port only to your own computer, as in `-p 127.0.0.1:7000:7000`. The sidecar logs a warning. |
| Broker | One development bootstrap address |
| Source, Catalog, Writers | Trusted producer identity, immutable catalog name and writer-to-schema-ID mapping |
| WriterSHA256 | Optional only for local fixtures. One SHA-256 per writer, covering the exact schema text. Confluent mode always uses the verified topic pins. |
| Destinations | Logical publisher names mapped to pre-existing Kafka topics |
| Subscriptions | Up to eight local bindings with topic, unique group and explicit [`partition`, `key` or `none`](../docs/design/ARCHITECTURE.md#order-and-throughput) ordering |
| PollRecords | Records per page, at most 500. Reduce for large events or slow ordered handlers |
| PageSeconds | Processing budget of 1–15 seconds per poll including retries and commits. An event that is not finished in time [counts as a failed attempt](../docs/operations/RECOVERY.md#failure-handling). |

## Delivery policy

Before opening a stream the engine checks the [topic catalog ID](../docs/design/PROTOCOL.md#catalog-id-for-a-pinned-topic). The example local configuration uses both retained writers. Use the packaged SDK with the same schema strings. A client that sends only the logical name will fail against this fixture.

One shared idempotent producer waits for all in-sync replicas. Up to 32 publish streams submit one batch apiece concurrently. Records within a batch use asynchronous callbacks. Receipts are returned after all callbacks finish. An event that Kafka certainly does not have is rejected. That is one that is too large, and one that was never sent because the topic does not exist or Kafka refused access. Any other broker error is conservatively unknown. A bad envelope or unrecognized writer is definitively rejected before submission. The sidecar reserves `sidecar.event-id` and `sidecar.source` headers. An event without them gets [an identity from its place in Kafka](../docs/evidence/foreign-events.md). One with only one of them, or with malformed framing, stops the stream. The sidecar does not check that the payload matches its schema.

Each active subscription owns one group consumer. Auto-commit is disabled. The engine keeps all records from one poll in fetched order, limits a poll to 500 records of at most 1 MiB each, and uses the client's separate byte and count window. It allows one concurrent Kafka fetch per broker, each requesting up to 4 MiB. A request returns up to 256 KiB per partition, or one whole batch if that is larger. Budget at least 4 MiB per partition leader for every active subscription, plus the poll being processed. An ordered subscription also [reads about 16 MiB ahead](../docs/evidence/ordered-catch-up.md) and takes one record per partition in turn, so that partitions are processed in parallel while catching up. Compressed records and a single oversized batch can exceed that. Capacity zero stops dispatch. Lowering capacity leaves active work intact. Deliveries are grouped into frames of up to 64 records. Partition ordering permits one outstanding record per partition. Key ordering permits one per key and partition. Records without a key share one order within their partition, and an empty key is not a missing key. Key ordering and unordered mode allow later completions behind a gap. A retry gets a new token and jittered backoff. Exhaustion after three attempts blocks progress. With partition ordering, the other partitions in the current page finish before the stream stops. With key ordering, other keys continue while a record is retried. Once it is exhausted, the engine sends nothing more behind it in its partition. Records there that were already sent still run and are delivered again. Only an explicit rejection under a configured unordered quarantine policy can resolve a failed record, after broker confirmation. See the [recovery policies and fault test](../docs/operations/RECOVERY.md). The count continues when the application reconnects, until the event succeeds or has stopped the subscription.

The engine commits the last successful record in each contiguous partition prefix at page completion, during drain and periodically during processing. It never commits the fetch position. It serializes these writes. If a broker fails, it keeps the consumer and repeats the commit for [up to 25 seconds](../docs/evidence/coordinator-loss.md), even past the deadline of the page. After that, or after any other failure, it abandons the consumer. A group rebalance may proceed between polls. While processing a poll the consumer defers rebalancing for a bounded interval. A page deadline, canceled stream or unrecoverable error invalidates tokens and closes the consumer. A fresh stream starts at committed progress. Successful effects can repeat. Handlers must tolerate duplicates.

A client drain stops new dispatch and permits outstanding results. The SDK can return events that no handler has seen, which uses no retry. Unsent records and unresolved retries replay on the next subscription. SIGTERM requests subscriber drain and gives gRPC 15 seconds before forced stop. Idle publishers should send drain before shutdown. Missing receipts remain uncertain.

The engine holds the subscription name through consumer close. A second live owner gets ALREADY_EXISTS. During drain or after RPC cancellation the engine returns UNAVAILABLE until cleanup completes. The [Kotlin SDK](../sdk/README.md#subscribe-in-an-application-that-does-more) reopens after a sidecar drain. To pause longer than a page budget, drain the client and reopen later. Setting credit to zero mid-page leaves the original deadline in force. See [restart and pause results](../docs/evidence/lifecycle.md).

## Limits to qualify

A slow partition or key can delay the next poll for every partition on that subscription. The short page budget is deliberately conservative. Tune it with measured handler times. The limits for events count their encoded size, without Kafka fetch buffers, decompression, gRPC framing and Go runtime overhead. A poll can have any total size. A single event over 1 MiB [stops the subscription](../docs/evidence/unfinished-events.md), and a smaller `PollRecords` does not change that. Verify process memory under sustained load, multi-member rebalances and coordinator outages before production use. See [M3 evidence](../docs/evidence/M3-local.md).
