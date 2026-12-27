# Performance and correctness evidence

[Milestones](MILESTONES.md) · [Delivery rules](ARCHITECTURE.md) · [Protocol](PROTOCOL.md)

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
| Ordered poison record versus total handler outage | Ordered partition blocks. Other partitions progress where possible. Widespread failures do not flood quarantine. |
| Dead-letter publication fails or process dies after that publication | No premature source commit. Duplicate quarantine is detectable and replayable. |
| Registry or credentials unavailable, then restored | Known mappings follow cache policy, unknown mappings fail visibly and recovery does not require data loss. |
| JVM ↔ sidecar Avro fixtures | Both directions preserve writer/reader evolution, defaults, logical types, references, optional keys, empty values, tombstones and repeated binary headers. |
| Zero credits, slow sink, oversized record and saturation | Control traffic progresses. Memory stays bounded. Throttling and recovery are observable. |
| Missing offsets or retention overrun | Unexpected reset fails visibly. New group uses its approved start policy. |
| Rolling upgrade, replica scale, group churn and hard kill | Correct ownership, safe recovery, real loopback isolation and no dependency-driven restart storm. |

Use Go race detection, fuzz malformed frames and randomized state-machine tests for completions, retries and ownership changes. Add mixed SDK/server version tests, multi-broker fault injection, credential rotation and a sustained soak before pilot sign-off. A 72-hour soak is a proposed starting point. Record actual duration and observed drift.
