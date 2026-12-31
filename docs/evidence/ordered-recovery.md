# Ordered backlog recovery investigation

30 December 2026 · [Previous worker results](worker-benchmark.md#twelve-partitions-and-ordering) · [Reproduction](../../bench/perf/README.md#ordered-fetch-comparison)

**Update.** The engine now [reads ahead to mix partitions](ordered-catch-up.md), which removes the limit described here without smaller fetches. Later [load tests at the pod limits](pod-limits.md) lowered the per-partition target to 256 KiB to bound memory. The results below use 2 MiB unless stated.

**Decision.** Keep the delivery contract and release settings. The current scheduler already processes independent partition heads concurrently when a poll contains them. The limiting factor for this backlog is the mix of records reaching the scheduler. Take 8 KiB and 2 KiB forward as experimental settings. A global reduction carries a significant broker request cost and can penalize a hot partition. Do not reduce the target while the engine uses one fetch slot. [Three-broker catch-up](#live-catch-up-across-three-brokers) stalled in that configuration, and the current setting also fell behind with idle brokers.

## Docker results with the packaged Kotlin SDK

The operator ran the [ordered fetch comparison](../../bench/perf/README.md#ordered-fetch-comparison) on a single disposable Kafka broker, in descending target order. Native Kotlin ran first in each project. Ordered delivery, 12 partitions, 64 handler credits, 500 records per poll, 256 rotating keys and 65,536 records per phase. No artificial handler delays. All 72 phase rows matched the three logs. All 48 audits passed with progress on every partition and 524,292 records per group, or 3,145,752 records verified across the six groups. All projects were removed.

Each target links to all rounds including warm-up. The tables use medians of the three measured rounds. CPU sums Go and JVM CPU time for the backlog phase, including setup and drain. Recovery throughput measures a preloaded backlog with no concurrent publisher.

| Per-partition target | Backlog records/s (range) | Time to drain | CPU seconds | Single-partition polls / polls | Delivery frames | Fetch writes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [2,048 KiB](data/worker-44ae9d9d15.csv) | 2,952 (2,944–2,988) | 22.194 s | 32.29 | 121 / 132 | 64,296 | 3 |
| [8 KiB](data/worker-f2e4fc3679.csv) | 7,048 (6,982–7,107) | 9.298 s | 13.51 | 34 / 159 | 27,375 | 40 |
| [2 KiB](data/worker-6420fab237.csv) | 21,910 (21,377–21,979) | 2.991 s | 4.49 | 27 / 174 | 7,994 | 157 |

The 2 KiB setting delivered 7.42 times the baseline recovery rate while using about 86% less CPU time per backlog. Median Kafka Fetch writes per backlog rose from 3 to 157. These counts include prefetch. They are separate from commits, which rose from a median 132 to 174. Request cost per second matters for broker capacity because the faster worker also finishes sooner.

| Target | Concurrent records/s | Concurrent p99 per round (ms) | Median Fetch writes | Median frames |
| --- | ---: | --- | ---: | ---: |
| 2,048 KiB | 5,000 | 9.546, 9.726, 9.345 | 1,027 | 9,985 |
| 8 KiB | 5,000 | 9.248, 8.795, 8.877 | 1,027 | 9,985 |
| 2 KiB | 5,000 | 17.355, 9.002, 9.088 | 1,027 | 9,985 |

The concurrent test started with an assigned consumer and fresh traffic offered at 5,000 records/s. Its p99 measures scheduled publication to handler completion. All targets kept pace on average. There is no clear latency winner. At 2 MiB, each round had one single-partition marker poll followed by 1,024 polls covering all 12 partitions. With a backlog, the same target averaged 1.08 partitions per poll. The largest-partition bound below matched every measured SDK frame count in both phases at all three targets.

The individual projects ran sequentially on a home machine. Native backlog medians also varied from 402,448 to 651,218 records/s despite unchanged native configuration. Frame counts and poll composition give stronger evidence for the mechanism than timing ratios alone. Neither phase tested draining a backlog while new messages continued to arrive.

## Mechanism

1. The [engine](../../engine/subscribe.go) uses a single Kafka consumer per subscription. A broker Fetch request can fill a large client buffer. The default limits are one concurrent fetch, 4 MiB per request and 2 MiB per partition. They do not bound decoded memory by themselves.
2. In the [pinned client](../../engine/go.mod), franz-go v1.18.1, `pkg/kgo/consumer.go` calls `source.takeNBuffered` in `pkg/kgo/source.go`. For a positive record limit the client consumes a prefix of the first buffered partition before advancing to the next. The engine asks for at most 500 records. A backlog of thousands of tiny records from one partition can therefore occupy many successive polls.
3. The engine keeps a single poll under rebalance protection. In partition order, [Page.Next](../../engine/internal/delivery/page.go) skips later entries behind an unresolved head. With 64 credits and 12 partitions, a frame contains at most 12 records. If the poll contains only one partition, the limit is one.
4. For each poll, count the records belonging to its busiest partition. With one outstanding record allowed per partition, that count is a lower bound on successive delivery frames. Sum across pages. The bound was exact in the successful immediate-result simulations. Retries, byte limits, partial results and smaller windows can require more frames.
5. The [Kotlin SDK](../../sdk/kotlin/src/main/kotlin/pillion/Messaging.kt) waits for all decisions in a delivery frame. A slow handler can delay unrelated partition heads in that frame. This is an additional issue. Returning results earlier cannot create missing partition heads in a single-partition poll. (The SDK has since stopped [waiting for the whole frame](larger-deliveries.md).)

The [page tests](../../engine/internal/delivery/partition_mix_test.go) confirm that 500 ordered records require 500 frames on one partition and 42 frames across twelve balanced partitions, even if those records are grouped within the page. Sorting an already fetched page cannot improve the single-partition case.

## Loopback evidence

The [simulator harness](https://github.com/trydalv/Pillion/blob/98beb20/engine/simulator/poll_mix_test.go) runs isolated one- and three-broker kfake clusters. It launches a separate [engine test](https://github.com/trydalv/Pillion/blob/98beb20/engine/poll_mix_test.go) so the consumer uses the engine's pinned client. No additional dependencies. The [30 observations](data/poll-mix.csv) came from a single run of `go -C engine/simulator test -count=1 -v -run '^TestPollMix$' .`.

- `MIX` uses actual Kafka group polls, decoding, the ordered scheduler, immediate in-process successes and one explicit commit per completed page. The test independently checks IDs, offset order, per-frame exclusion, total deliveries, predicted frames, metrics and final committed group offsets. It isolates poll composition from handler and transport time.
- `RPC` drives the actual Subscribe loop over loopback gRPC with a Go peer that acknowledges each full frame immediately. It checks producer-recorded partition and offset positions, drain, group offsets and frame counts. Timing starts at the first received frame and ends at stream completion. This peer does no business work or Avro decoding. The run overlapped a Docker build, so treat timings as illustrative.
- All scenarios use twelve partitions and a window of 64. The main backlog consists of 65,536 small synthetic Avro transfers sent in bursts of 64, cycling over 256 keys. Each setting gets a fresh consumer group over the same data. Other fixtures use one key or larger producer bursts. The CSV includes successful Fetch request writes, including requests made ahead of need. Request counts can vary with scheduling.

### One broker, ordered backlog

| Partition target | Single-partition polls / total | Mean partitions per poll | Frames | Go RPC Fetch writes | Go RPC elapsed |
| --- | ---: | ---: | ---: | ---: | ---: |
| 2,048 KiB | 121 / 132 | 1.08 | 64,296 | 3 | 13.625 s |
| 8 KiB | 32 / 157 | 3.15 | 27,784 | 39 | 6.171 s |
| 2 KiB | 41 / 188 | 8.56 | 8,170 | 155 | 2.417 s |

The direct and gRPC paths agreed on poll counts, single-partition counts and frames. The 2 MiB baseline exactly reproduced the earlier Docker frame count. Smaller fetches let the scheduler see more partition heads. The second step from 8 KiB to 2 KiB reduced frames further but nearly quadrupled the Go RPC Fetch writes.

**Counterexample.** With one hot key and 8,192 records, all three settings required 8,192 frames. In the direct path, polls and commits rose from 17 to 128 and Fetch writes from 2 to 129. An ordered hot partition cannot usefully consume more credit. Producer batching also matters. With 1,024-record bursts across rotating keys, 2 KiB still needed 5,544 frames for 16,384 records. The fetch target is a byte limit with a batch progress exception, not a fixed number of records per partition.

### Three brokers and idle leaders

The first exploratory run retained one concurrent fetch and the client's five-second broker wait. The 2 MiB backlog trial finished in 0.23 s and the 8 KiB trial in 55.14 s. The 2 KiB trial had not completed when the shared 150 s test deadline expired, about 91 seconds into that trial. These timings include client setup and teardown and exclude gRPC. The failed sweep is separate from the completed CSV.

The engine's 100 ms poll timeout bounds the caller's wait for buffered data. It does not set the Kafka broker's Fetch wait. With one slot, an idle leader can delay requests to a busy leader. This is consistent with the pinned client's `MaxConcurrentFetches` documentation and the observed slowdown. The failed run did not trace each broker, so it does not establish how much time was spent on individual leaders.

For a bounded follow-up, the simulator alone set a 25 ms Fetch wait for all three-broker cases. The following direct-path trials used identical 65,536-record backlogs. The slot count controls concurrent broker requests independently of handler concurrency.

| Target | Fetch slots | Nonempty polls | Frames | Fetch writes |
| --- | ---: | ---: | ---: | ---: |
| 2,048 KiB | 1 | 132 | 64,420 | 4 |
| 8 KiB | 1 | 189 | 29,583 | 110 |
| 2 KiB | 1 | 410 | 18,464 | 459 |
| 2,048 KiB | 3 | 132 | 63,892 | 25 |
| 8 KiB | 3 | 135 | 24,980 | 102 |
| 2 KiB | 3 | 182 | 9,175 | 415 |

The smaller target and extra slots can improve partition coverage together. More slots also allow more buffered data, and shorter broker waits can increase idle request volume. These are simulator diagnostics. The Docker comparison changes only the per-partition target. The release build changes none of these settings.

### Live catch-up across three brokers

**Result.** With one fetch slot and the client's default five-second broker wait, idle brokers stop an ordered consumer from keeping up. This includes the current 2 MiB release setting. Three slots kept up in all nine cases. Smaller fetches with one slot made the stall much worse. Treat the slot count as the first change to qualify, ahead of the per-partition target.

The [broker test](https://github.com/trydalv/Pillion/blob/98beb20/engine/catch_up_test.go) drives the actual Subscribe loop over loopback gRPC against three simulated brokers. It preloads 16,384 records, then offers 40,960 more at 5,000 records/s from the first delivery. Partition `p` of 12 is led by broker `p % 3`, checked through metadata. `balanced` rotates 256 keys. `idle` uses only keys landing on the four partitions of broker 0. `hot` uses one key. Each case has a 30-second limit. The peer acknowledges immediately and does no Avro or business work.

| Profile | Target | One slot: caught up | One slot: live p99 | Three slots: caught up | Three slots: live p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| balanced | 2,048 KiB | 3.06 s | 2.03 s | 3.14 s | 2.00 s |
| balanced | 8 KiB | 1.54 s | 1.05 s | 1.13 s | 0.81 s |
| balanced | 2 KiB | 0.96 s | 0.67 s | 0.37 s | 0.26 s |
| idle | 2,048 KiB | not while input continued | 15.03 s | 3.91 s | 2.36 s |
| idle | 8 KiB | unfinished, 53,945 of 57,344 undelivered | n/a | 1.73 s | 1.22 s |
| idle | 2 KiB | unfinished, 56,825 undelivered | n/a | 0.85 s | 0.55 s |
| hot | 2,048 KiB | not while input continued | 11.79 s | 4.55 s | 1.83 s |
| hot | 8 KiB | unfinished, 56,064 undelivered | n/a | 4.73 s | 1.97 s |
| hot | 2 KiB | unfinished, 57,152 undelivered | n/a | 4.07 s | 1.87 s |

The table uses the sequential run. An earlier run with the three profiles in parallel gave the same completion and stall pattern with different timings. Both are in the [raw observations](data/broker-catch-up.csv), with a single-broker run of `TestLiveCatchUp`. Times start at the first delivery. `startup_ms` records the wait before it, which reached 10 seconds with one slot and at most 21 ms with three.

- The one-slot stalls match the pinned client's documentation. It issues requests to brokers in turn, and a broker with no data may hold the only slot for the whole wait. The one-slot runs in `idle` and `hot` made only eight or nine Fetch writes each. The test did not trace individual requests.
- With three slots, smaller targets still improved `balanced` and `idle`. They did not help `hot`, as expected from the frame bound above, and increased its Fetch writes from 304 to 904.
- Three slots equal three brokers here. A larger cluster can have more idle leaders than slots, so a fixed three is unproven there. Compare a shorter broker wait and the client's default of one slot per broker.
- More slots allow more buffered data. The 4 MiB limit applies per request. Peak memory was not measured here. See the Kafka comparison below.

These are simulator results. They establish the interaction. They do not predict Confluent Cloud timings. No release setting changed.

### Fetch policies on three Kafka brokers

**Result.** The stall reproduces on real Kafka with the release setting. One fetch slot per broker removes it in both rounds of the balanced, idle and hot profiles. Two slots over three brokers still fall behind, so a fixed count is unsafe on a larger cluster. A 250 ms broker wait with one slot shortens the delay but does not keep up.

[The runner](https://github.com/trydalv/Pillion/blob/98beb20/engine/fetch-policy.ps1) started three disposable cp-kafka 7.8.0 brokers with replication factor three on a 4-CPU Linux host, 30 December 2026. It used the same profiles, load and gRPC peer as the simulator sweep. Two rounds ran in opposite policy order. All 57 cases passed their order, duplicate and offset checks. See the [raw observations](data/fetch-policy.csv). An earlier attempt was discarded after the test misreported an unfinished case as a transport error. Its completed cases showed the same pattern.

Each traffic cell gives time to catch up with live input / live p99, in seconds, for rounds 1 and 2. `behind` means the consumer had not caught up when input stopped. `unfinished` means records were still undelivered after 30 seconds.

| Policy | Balanced | Idle brokers | Hot partition | Peak buffered MiB | Peak process MiB |
| --- | --- | --- | --- | --- | --- |
| 2,048 KiB, 1 slot, 5 s (release before the fix) | 1.9 / 1.3; 3.2 / 1.9 | behind / 14.0; behind / 13.6 | behind / 11.2; behind / 11.2 | 4.1 ; 4.1 | 57 ; 63 |
| 2,048 KiB, 2 slots, 5 s | 1.9 / 1.4; 2.7 / 1.8 | behind / 7.4; behind / 7.9 | behind / 6.9; behind / 7.0 | 8.0 ; 8.0 | 74 ; 80 |
| 2,048 KiB, 3 slots, 5 s | 2.9 / 1.9; 2.1 / 1.5 | 2.9 / 2.0; 2.9 / 1.9 | 3.4 / 1.6; 3.1 / 1.9 | 12.1 ; 12.1 | 93 ; 88 |
| 2,048 KiB, per broker, 5 s | 1.5 / 1.1; 2.0 / 1.5 | 2.6 / 1.8; 2.4 / 1.7 | 4.4 / 1.7; 2.3 / 1.2 | 12.1 ; 12.1 | 92 ; 98 |
| 2,048 KiB, 1 slot, 250 ms | 2.6 / 1.9; 2.5 / 1.5 | behind / 2.9; behind / 2.2 | behind / 2.1; behind / 1.7 | 4.1 ; 4.1 | 57 ; 56 |
| 8 KiB, per broker, 5 s | 1.5 / 1.0; 1.0 / 0.8 | 1.6 / 1.1; 1.9 / 1.4 | 3.9 / 1.8; 3.4 / 1.8 | 0.1 ; 0.1 | 34 ; 34 |
| 8 KiB, 1 slot, 250 ms | 1.8 / 1.2; 1.9 / 1.2 | unfinished | unfinished | 0.0 ; 0.0 | 34 ; 34 |

- The memory columns come from a separate profile with a 48 MiB backlog of incompressible 1 KiB payloads. Buffered bytes count encoded keys, values and headers held by the Kafka client. Each extra slot added about 4 MiB, matching the per-request limit. Process size covers the test process including producer and peer, so compare differences only. Compressible data can exceed these figures because the limit applies before decompression.
- 8 KiB with one slot per broker kept up and buffered far less, at the cost of many more requests in the memory profile (about 3,140 against 25). It gave no consistent gain for idle or hot traffic. Treat it as a later tuning option.
- The release setting also stalled once in the evenly keyed memory profile. Round 2 reached a 14.2 s live p99, against 5.0 s in round 1.
- 8 KiB with one slot remained unfinished with idle brokers and hot partitions even at a 250 ms wait.

**Proposal, [now applied](#fix-applied-to-the-engine).** Set `MaxConcurrentFetches(0)`, the client's default, and keep the 2 MiB target and broker wait. Before release, confirm the pod memory budget for one 4 MiB response per broker, or lower `FetchMaxBytes`. This run excludes the Kotlin SDK, handler work, leader changes, compressible payloads and clusters above three brokers.

### Fix applied to the engine

The regular engine now uses `MaxConcurrentFetches(0)`. The 2 MiB partition target, 4 MiB request limit and broker wait are unchanged. Release-build behavior above this section describes the engine before the change.

Raising the slot count alone exposed a second failure. The engine rejected any poll above 16 MiB of encoded events, after the records had been fetched. With eight simulated brokers, 48 KiB payloads and a handler that paused for one second, the stream ended with `ResourceExhausted`. A reconnect would fetch the same records. The total check is gone. A poll remains limited to 500 records of at most 1 MiB, and the application window still bounds outstanding bytes to 16 MiB.

[TestLeaders](../../engine/simulator/leaders_test.go) covers both cases with the regular build, eight brokers and sixteen partitions. With one slot, the idle-broker case could not deliver 20 records in 60 seconds. With the slot change and the old check, the large-payload case failed. Both pass with the fix.

```powershell
go -C engine/simulator test -count=1 -v -run '^TestLeaders$' .
```

The following passed with the fix on 30 December 2026. The Docker suites used the unchanged PowerShell scripts on the same Linux host. Image builds substituted a local Go module cache and a Maven Central mirror because of sandbox network limits.

| Check | Result |
| --- | --- |
| `engine/test.ps1`, one Kafka broker, race detector | `M3_KAFKA_OK`, 16,884 handoff records, transactions and unsupported input |
| `engine/recovery.ps1`, three brokers with leader loss and process kills | 13,100 source records, 13,099 processed, 1 quarantined and replayed, 0 missing |
| `sdk/test.ps1`, packaged Kotlin SDK | Restarts, compatibility phases, partition placement and `M4_SDK_OK` |
| `go -C engine/simulator run .` and `TestLeaders` | Passed |

Still open are peak memory in the pod limit with a real workload, compressible payloads, a leader change under live load and the Kotlin worker benchmark on several brokers.

## Constraints on a fix

- Preserve read-committed isolation, one unresolved attempt per ordered partition, byte and record limits, page deadlines, drain, and prefix-only commits. Retain every polled record until resolved or safely abandoned. Never advance past a failed or unacknowledged head.
- Do not accumulate arbitrary lookahead across polls. Even a few extra pages can be filled by the same hot partition. A second poll under rebalance protection needs its own ownership analysis. An unbounded queue risks both memory exhaustion and late rebalances.
- Avoid a cluster-wide constant chosen from tiny local payloads. Compare request budgets, broker latency, representative compressed batch sizes, skew, assigned partitions, memory and recovery time. A worker must make progress on a backlog while traffic continues.
- If fetch tuning is insufficient, compare fixed replicas and a bounded partition-aware intake design before changing v1. Sending multiple unresolved records from one ordered partition to today's concurrent SDK would break the ordering model. A serial SDK lane would require negotiated delivery semantics and tests for partial failure, unstarted records, cancellation, drain, stale results and replay.

## Next decision

The simulator now covers catch-up under live traffic with idle leaders and a hot partition. The [fetch policy comparison](#fetch-policies-on-three-kafka-brokers) confirms it on real Kafka. One slot per broker is [applied and requalified locally](#fix-applied-to-the-engine). Next, measure the packaged Kotlin worker on several brokers with compressible payloads, realistic producer batches, a leader change and the pod memory limit. Vary the per-partition target only after that. Track time to resume steady lag, worst partition lag, live p99, Fetch writes per second and commit latency. Check deadline failures, offset gaps, duplicate effects and orderly handoff before any rollout.

Prefer the largest target that clears the pilot recovery objective within the request and memory budgets. Those budgets are still open. Leave the option confined to the [benchmark build](../../engine/poll_bench.go) until those checks pass. The [regular build](../../engine/poll_policy.go) keeps the existing 2 MiB behavior.
