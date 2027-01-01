# Engineering review, 29 December 2026

> [!NOTE]
> This is a snapshot from before the first release, kept as history. Several findings have been fixed since. See the [roadmap](ROADMAP.md) and the [fresh look of 1 January 2027](../evidence/fresh-look.md).

[Milestones](MILESTONES.md) · [Qualification tests](VERIFICATION.md) · [Architecture](../design/ARCHITECTURE.md)

**Decision proposed for the pilot** — Keep the Go sidecar, streaming gRPC, Avro, Kotlin SDK and franz-go. Keep the sidecar in the application pod and scale whole workers. Start with a fixed replica count. Defer the v1 freeze, autoscaling by default and wider adoption until the tests below give us a workload we can support. There is no evidence yet for sizing a production pod.

**Follow-up.** The [lifecycle experiment](../evidence/lifecycle.md) reproduced the silent exit on a clean sidecar shutdown. The [roadmap](ROADMAP.md) has the remaining work. Benchmark the packaged SDK against the actual engine after testing input compatibility.

## What the evidence supports

| Area | What worked | Limit of the evidence |
| --- | --- | --- |
| [M1 comparison](../evidence/M1-local.md) | The short full-path franz-go benchmark verified 49,982/s at 8.525 ms median round p99. Native Kotlin verified 49,994/s at 7.581 ms. | At 100k offered, those p99s diverged to 146.143 and 12.301 ms. Further trials varied substantially. These are benchmark programs, and this comparison excluded group commits. |
| [M1 worker scaling](../evidence/M1-local.md#consumer-group-scaling-and-crash-recovery-b03fe34) | 1, 2, 4 and 6 workers processed equal aggregate demand over 12 balanced partitions. The crash trial had 120 extra attempts and zero omissions. | Each normal burst lasted 4.8 seconds. Workers had joined in advance. Neither KEDA reaction time nor better tail latency was demonstrated. |
| [M2 protocol](../evidence/M2-local.md) and [M4 SDK](../evidence/M4-local.md) | Go and Kotlin interoperated. A separate Maven consumer reconciled 132 identities, including evolution, retry and a tombstone. | Synthetic schemas, keys, identities and a disposable broker. Existing JVM producers and retained records still need qualification. |
| [M3 delivery](../evidence/M3-local.md) | Prefix checks, cancellation and handoff covered a 500-record poll with 100 credits and a separate 16,884-event backlog case. | Sampled Go heap after forced GC does not establish peak pod memory or fairness under sustained contention. |
| [M5 cloud wiring](../evidence/M5-local.md) | Verified configuration, local TLS registry stub, pinned schemas, image checks and offline rendering. | No cloud access. The preflight pings Kafka and resolves pins. It cannot establish topic access, group progress or safe rotation. |
| [M6 recovery](../evidence/M6-local.md) | Two three-broker runs accounted for 11,300 and 14,400 records respectively. Each produced two copies for one quarantined position and one isolated replay. | One partition per topic. [The test](../../engine/m6_test.go) faults the leader during paced publication, then tests consumers and kills Go test processes. It does not exercise simultaneous Kotlin handler load, failover and scale changes. |
| [M7 operations](../evidence/M7-local.md) | Local shutdown, trace export and collector loss tests passed. Both deployment variants rendered. | Parsing queries and rendering YAML leave alert behavior, dashboard data, hosted CI, admission, rollout and rollback unverified. |

## Findings that affect adoption

### 1. A working gRPC listener can hide a stopped subscription

At review time, [Messaging.kt](../../sdk/kotlin/src/main/kotlin/pillion/Messaging.kt) returned normally after a server-initiated drain. A new stream racing the previous consumer's cleanup could receive ALREADY_EXISTS. The [worker](../../deployment/confluent/worker.yaml) checks local gRPC health and has no application readiness check. A long-lived application could stay up without its required subscription. The local baseline reproduced this risk. No production incident was reported.

The SDK now reopens after peer drain unless the application is stopping. The engine distinguishes a retiring consumer from a live competitor. The [Kotlin example](../../sdk/README.md#supervise-a-worker) shows how to observe terminal failures and bound shutdown. A pilot still needs application readiness and an operator signal for a lost required subscription, along with evidence of progress when a backlog exists.

The [stall rule](../../deployment/observability/rules.yaml) needs positive in-flight work. A closed stream has zero. A single handler success can also mask one stalled partition. Monitor required subscription state and independent group progress alongside the existing counters. A healthy idle replica can own no partitions.

### 2. Decide which source records may reach a handler

At review time [the consumer](../../engine/subscribe.go) left fetch isolation at the [pinned franz-go default](https://github.com/twmb/franz-go/blob/v1.18.1/pkg/kgo/config.go), ReadUncommitted. [Kafka isolation semantics](https://kafka.apache.org/41/configuration/consumer-configs/#isolation.level) allow records from aborted transactions in this mode. Transactional upstream use is unknown. The [simulator](../evidence/transactions.md) reproduced premature delivery. The engine now requests committed reads and passed the local Kafka test. Verify the delay with pilot producers and their transaction durations before admission.

[Go decoding](../../engine/publish.go) requires both sidecar identity headers even for tombstones. [Cloud pins](../../engine/internal/cloud/cloud.go) reject schema references. The original catalog name check missed differences in schema bytes. The [pinned topic ID](../design/PROTOCOL.md#catalog-id-for-a-pinned-topic) now includes the exact writer set. A bad record can still fail an entire poll before any handler runs. A Kotlin datum decode failure can also terminate the stream before a rejection can be sent.

Start with a supported topic profile and a versioned catalog shared by SDK and sidecar. Test retained writers as well as the newest producer. Prefer an existing stable business identity when a topic lacks sidecar headers. Do not silently generate IDs or use a position to deduplicate separate publications. Keep unsupported topics on their existing path until there is an approved mapping and a recovery procedure.

### 3. Measure where each batch waits

The [benchmark](../../bench/loop/publish.go) queues pending frames. Today's Kotlin publisher waits for a full batch of receipts and [Go](../../engine/publish.go) waits for all callbacks before processing the next batch on that stream. With 64 records and a hypothetical 10 ms complete batch cycle, one stream can sustain at most about 6,400 records/s. This is arithmetic, not a forecast. More consumer pods cannot remove this wait.

Keep one in-flight batch as the reference. If measured receipt wait dominates, compare a bounded pipeline on both peers with count and byte limits, per-attempt correlation and interruption tests. Never silently advance past an uncertain predecessor where strict publication order is required. Keep the native Kotlin control and allow workload-specific exceptions if the extra hop misses the agreed budget.

### 4. The unit of failure is often the page or stream

One poll shares a deadline across all its partitions. The Kotlin single-event helper also waits for the slowest event in each delivery frame before sending that frame's results. At 500 ordered records on one partition and 20 ms per handler, processing alone consumes the example's 10 seconds. Retries, RPCs and commits need additional time. A deadline can interrupt a page even with healthy handlers. Periodic prefix commits may still preserve partial progress.

Measure smaller pages first. Test a delayed handler alongside fast partitions and a second subscription. Consider independently completing results or partition-specific scheduling only if measurements justify the added state. (Follow-up on 31 December: the helper now [sends each result when it is ready](../evidence/larger-deliveries.md). The shared deadline remains.) Preserve bounded memory, prefix commits and fresh tokens on reconnect. The failure breaker is per pod. Test whether reassignment during an outage moves failures to fresh workers before enabling lag scaling.

### 5. Make the pilot test developer effort

The [sample](../../sdk/sample/src/main/kotlin/Transfer.kt) still asks the application to supply schema files, construct a codec, supervise the stream and handle duplicates. For 10–50 applications, package the approved schemas and binding metadata once per contract version. Provide a plain Kotlin example for a long-running worker, including a terminal failure and a duplicate-safe external call. Keep the application responsible for business completion and reconciliation of uncertain outcomes. Avoid making every team implement reconnect logic or decide Kafka settings.

Ask a team unfamiliar with Kafka to onboard using only the guide and published artifacts. Measure time to the first confirmed event and record each point requiring platform intervention. Ask them to explain a missing receipt, restart during processing and identify who can authorize replay. Fix the guide or SDK wherever they need to understand group mechanics or access broker credentials.

### 6. Make a tested version reproducible

This review includes uncommitted M3–M7 files on `feature/m3-delivery-engin` based on `dbcc9b1`. That commit alone cannot reproduce these results. The [workflow](../../.github/workflows/sidecar.yaml) generates bindings separately from the engine build, which consumes checked-in Go sources. Compare generated and checked-in bindings, run the assembled revision from a clean checkout, and tie the image digest, SDK artifact, catalog and evidence to the same revision. Keep the previous compatible set for rollback.

## Review scope

Documentation-only review. Used `git status --short --branch`, `git log -1 --oneline`, `git ls-files`, `Get-Content` and `Select-String` to inspect the working tree, pinned client source, tests, deployment templates, recorded M1–M7 evidence and both retained M6 test logs and exit markers. No new runtime, performance or cloud tests were run. The proposed follow-up work is tracked in [milestones](MILESTONES.md).
