# Performance and correctness evidence

[Milestones](MILESTONES.md) · [Delivery rules](../design/ARCHITECTURE.md) · [Protocol](../design/PROTOCOL.md)

## Round 2 combined failures

Use the [scenario matrix and local evidence](../evidence/ASTRA-round-2.md) with disposable groups and synthetic events. Record versions, limits, fault times, group positions by partition, total deliveries, stable business identities, durable effects and peak memory. Keep each run separate. Run the control without faults first.

1. Run `go -C engine/simulator test -count=1 -run '^(TestCombinedFailures|TestAccess)$' .` on a race-capable host. Repeat with a real coordinator interruption during a final retry and a separate quarantine outage. Require the same stop token or wait gate and verify each unconfirmed write independently.
2. Replace a worker after a durable inbox transaction and before acknowledgement. Then repeat during a rolling version change in each supported direction. Hold a handler through the shutdown deadline. Reconcile the committed prefix, returned work and duplicates after reassignment.
3. Replace a disposable topic and introduce an unconfigured writer. Correct the catalog and verify the exact resumed position. Separately rotate test credentials while work is pending. Confirm failure classification, absence of secret values in logs and eventual catch-up.
4. Use the [work tests](../operations/WORK-TESTS.md) for the D10 baseline. Repeat concurrent ordered consumption and large publications during broker loss in an isolated test cluster. Compare per-container peaks, throttling, restarts, lag, retries and time to recover. Record any unverified cases as open.

## Qualification of the current implementation

These are proposed experiments from the [December review](REVIEW.md). The existing scripts exercise parts of them. No single script currently runs this sequence. Start with the packaged Kotlin artifact, the current Go binary, isolated Kafka and disposable groups. Record the unmodified result first, including failures. Use the [reconciliation checks](#correctness-oracle) throughout.

### Subscription lifecycle

Keep the Kotlin process alive with a required subscription and a second independent subscription. Record stream opens and exits, application readiness, handler starts and completions, committed positions from an independent client, and every durable effect by source and ID. Use one consumer for the baseline and repeat during handoff with a second worker.

| Fault or control | Required result for the pilot |
| --- | --- |
| Restart only the sidecar, first with orderly drain and then a hard kill between effect and acknowledgement | The original Kotlin process resumes with fresh tokens and processes a new sentinel event. A repeated delivery is safe. Record recovery time. No silent exit or second effect. |
| Reopen before the old consumer finishes closing, then try a genuinely competing subscriber | A legitimate replacement can recover within the agreed window. A live owner keeps exclusive rights. No indefinite retry of a duplicate handler registration. |
| Complete the application's own drain signal or cancel it mid-handler | Graceful completion does not reopen the stream. Cancellation never acknowledges unfinished work. A replacement resumes from a safe checkpoint. |
| Remove the required subscription, fail decoding or block an ordered head while the gRPC health check succeeds | Required capability becomes visibly degraded. Confirm the operator signal, repair the cause and verify progress resumes. Keep a healthy idle replica without assigned partitions as a negative control. |
| Start at zero capacity, restore credit, then reduce to zero during a page | Initial pause avoids joining. Observe deadline, ownership and outstanding results after a later pause. Define a bounded policy for a long pause with assigned partitions. |

Run `./sdk/test.ps1` for the [single-worker restart fixture](../../sdk/sample/src/main/kotlin/Lifecycle.kt). It uses the SDK from the Maven export, keeps both jobs in the same JVM and reads committed positions from a separate Go client. Check [the evidence](../evidence/lifecycle.md) for the measured cases. Repeat with a second worker and the deployment's actual readiness and alert wiring. Do not compensate by restarting every pod on a broker outage.

### Input compatibility

Use synthetic data at home. Run the [mixed-version and partition fixture](../evidence/compatibility.md) with the benchmark JVM and the packaged SDK. Before the pilot, repeat both directions with the organization's approved serializer and client configuration. Record the topic profile, supported inputs and explicit exclusions.

- Run the [transaction fixture](../evidence/transactions.md) on the simulator and disposable Kafka. Interleave ordinary, committed, aborted and open transactional records. Record which reach a handler, which can be committed and how long later records wait. For committed reads, require no effects from aborted or still-open transactions and verify eventual progress over gaps after resolution.
- Compare key bytes and actual partition placement for the same test keys and partition count. Include null and empty keys, duplicate binary headers, tombstones, missing and conflicting identity headers, old writers, unknown writers and malformed data. Verify an unsupported record cannot be silently skipped.
- Test old reader with new writer and new reader with old writer. Include an SDK codec with different schema bytes under the same catalog name. Verify detection before use, roll out compatible readers first, then test rollback with retained records. Document any unsupported references or logical types.
- Run an ordered application against a deliberately unordered binding. Require an explicit configuration or startup failure before business processing if ordering is mandatory. Test replay after ownership loss with an idempotent or version-checked effect.

### SDK and engine benchmark

Start with the [one-worker Docker runner](../../bench/perf/README.md). Record the profile, worker order, raw per-round values, audit counts and limits in the [benchmark evidence](../evidence/worker-benchmark.md). Reject incomplete runs. Compare like phases at matched achieved rates before attributing latency differences to the sidecar.

For [ordered recovery](../evidence/ordered-recovery.md), preload a known backlog and keep producing while the consumer catches up. Sample per-partition end and committed offsets over time. Compare time to clear the initial backlog, peak lag, p99 for fresh records, Kafka requests, CPU and memory. Include balanced keys, one hot partition, multiple leaders and a leader change. Repeat offset audits after interruption. A backlog-only rate above the input rate is insufficient to establish recovery under ongoing load.

1. Run the public Kotlin streaming API and Go engine together, using actual codecs, receipt processing, handlers and group commits. Keep a native Kotlin comparison with identical data, durability, isolation and handler work. Use the historical [M1 experiment](#m1-experiment) to isolate costs, never as a substitute for this measurement.
2. Start at one fixed worker with 64-record publish batches and the SDK's default concurrency. Measure publishing and consuming separately, then concurrently. Repeat with partition ordering, key ordering and unordered processing. Compare 1 and 12 partitions, uniform keys and one hot partition. Add a second subscription while the first stalls.
3. Measure schedule delay, batch fill, send-to-receipt time, handler and frame completion, commit latency, time to durable effect, per-partition lag, retries, unresolved publications and peak process memory. Include Go, JVM and collector costs separately. Compare telemetry off and on. Repeat each selected steady load at least three times after warm-up and report dispersion.
4. Inject one slow handler, repeated transient failures and a full dependency outage. Exercise a page near its deadline and a partial batch receipt followed by disconnect. Verify priority failures cannot be hidden by unrelated successes. Repeat broker loss during active processing. Compare multiple fixed workers before adding KEDA.
5. Run a local Prometheus and collector setup to evaluate the rule fixtures and correlate live series with the independent ledger. Check missing series, positive lag with zero in-flight work, partition skew and recovery notifications. Use Grafana to verify workload and namespace selection. Preserve sanitized measurements for each trial.

**Decision rules** — If receipt wait dominates, compare one batch with a small bounded pipeline and replay the same disconnect cases. If one slow handler dominates, compare smaller pages or earlier per-record results first. If a hot partition or downstream service limits progress, resolve that constraint before increasing workers. Keep the simpler path where it satisfies the pilot budget. Report unknown budgets as open.

## M1 experiment

The main risk is the extra hop and allocation cost at high rates of small Avro messages. No production rates, latency budget or resource limits have been supplied. Obtain representative peak records/s and MiB/s per pod, size percentiles, bursts, key skew, partition counts, handler time and acceptable added p99 latency. Record unknowns and begin local comparisons in parallel.

| Test path | Question |
| --- | --- |
| Native Kotlin/JVM Kafka producer and consumer | What does the established approach cost? |
| Kotlin SDK harness ↔ Go gRPC loopback with synthetic sink/source | What is the local transport, copying and batching overhead? |
| Go ↔ Kafka for franz-go and confluent-kafka-go | How do clients compare under identical durability and workload settings? |
| Kotlin ↔ sidecar ↔ Kafka with each client | What does the full application pay per record and per MiB? |

1. Generate deterministic Avro fixtures with stable IDs, variable keys and realistic entropy. Target small serialized sizes such as 256 B, 512 B and 1 KiB. Include a larger tail. Report actual sizes. Test both uniform keys and a concentrated hot key.
2. Use real Kafka locally and a compatible registry for integration. Compare the same topic layout, dataset, codec, acknowledgements, idempotence, compression, handler delay, commit policy, CPU limits and network conditions. Measure publication and consumption separately and together.
3. Warm the JVM, connections and schema caches. Run cold-start cases separately. Start with a rate sweep such as 1k, 10k, 50k and 100k events/s where feasible. These are probes, never acceptance targets. Increase until lag or queues grow persistently, then test recovery. Include repeated steady-state runs and report variability.
4. Vary one factor at a time. Compare single-record frames with batches bounded by count, bytes and wait time. Vary credit windows, partition count, slow handlers, compression, validation, ordering and multi-subscription contention. Measure fairness when one subscription stalls.
5. Measure offered and confirmed rates, unique processed events, bytes/s, latency p50/p95/p99, lag and oldest age, CPU, peak RSS, allocation rate, GC pauses, queue depth, connections, retries and throttling. Include both Kotlin and Go resource costs. Track time from scheduled submission to broker confirmation and separately to handler completion. Report errors, timeouts and load-generator saturation.
6. Repeat a representative subset in an approved non-production Confluent environment before claiming cloud capacity. Coordinate load limits and costs. Do not use production credentials or topics for stress tests.

Report the highest sustained rate meeting the agreed latency and resource budget without growing backlog. Compare the sidecar with the native baseline at equal achieved rates. If no target is available, publish the capacity curve and leave production suitability open. Select the Go client using delivery correctness, rebalance control, registry compatibility, throughput, tail latency, memory, native packaging and support. If neither works, revisit the design before freezing v1.

Store commands, versions, hardware, pod limits, topic layout, generator seed, warmup, duration, repetitions, sanitized measurements and decision under `docs/evidence/`. Never fabricate a result or commit raw production data.

## Correctness oracle

Use a deterministic source ledger and an independent sink recording stable IDs, source positions, delivery attempts and completions. Reconcile confirmed publications against the test topic, then each subscription against its expected records, successful effects, confirmed quarantine and explicitly unresolved work. Track unknown publishes separately. Fail on any unexplained omission, false success, commit beyond an unresolved record or prohibited ordering violation. Count redeliveries separately from duplicate business effects. Recheck after restart and catch-up.

| Injected condition | Required observation |
| --- | --- |
| Poll 500 records with room for 100, then terminate | No fetched tail lost. Only safely completed progress survives. |
| Delayed earlier event, later ACKs, numerical offset gaps | Safe prefix only. No runaway gap buffer or permanent wait for nonexistent offsets. |
| Duplicate ACK, stale token, timeout, reconnect or revoked partition | No double credit, stale commit or accidental success. |
| Kill application after effect and before ACK, then kill sidecar after ACK and before commit | Redelivery possible. Demonstration idempotent sink applies one business change. |
| Broker failure or lost publish result mid-batch | Confirmed records remain visible. Distinguish rejection from uncertainty per item. |
| Poison record versus total handler outage | No event gets more than three attempts, and each one is visible. The rest of the page progresses where the ordering allows it. The application then gets its own exception, or the subscription waits if that is configured. Widespread rejections do not flood quarantine. |
| Dead-letter publication fails or process dies after that publication | No premature source commit. Duplicate quarantine is detectable and replayable. |
| Registry or credentials unavailable, then restored | Known mappings follow cache policy, unknown mappings fail visibly and recovery does not require data loss. |
| JVM ↔ sidecar Avro fixtures | Both directions preserve writer/reader evolution, defaults, logical types, references, optional keys, empty values, tombstones and repeated binary headers. |
| Zero credits, slow sink, oversized record and saturation | Control traffic progresses. Memory stays bounded. Throttling and recovery are observable. |
| Missing offsets or retention overrun | Unexpected reset fails visibly. New group uses its approved start policy. |
| Rolling upgrade, replica scale, group churn and hard kill | Correct ownership, safe recovery, real loopback isolation and no dependency-driven restart storm. |

Use Go race detection, fuzz malformed frames and randomized state-machine tests for completions, retries and ownership changes. Add mixed SDK/server version tests, multi-broker fault injection, credential rotation and a sustained soak before pilot sign-off. A 72-hour soak is a proposed starting point. Record actual duration and observed drift.
