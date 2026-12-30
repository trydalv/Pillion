# Ordered backlog recovery investigation

30 December 2026 · [Previous worker results](worker-benchmark.md#twelve-partitions-and-ordering) · [Reproduction](../../bench/perf/README.md#ordered-fetch-comparison)

**Decision.** Keep the delivery contract and release settings. The current scheduler already processes independent partition heads concurrently when a poll contains them. The limiting factor for this backlog is the mix of records reaching the scheduler. Take 8 KiB and 2 KiB forward as experimental settings. A global reduction carries a significant broker request cost and can penalize a hot partition.

## Docker results with the packaged Kotlin SDK

The operator ran the [ordered fetch comparison](../../bench/perf/README.md#ordered-fetch-comparison) on a single disposable Kafka broker, in descending target order. Native Kotlin ran first in each project. Ordered delivery, 12 partitions, 64 handler credits, 500 records per poll, 256 rotating keys and 65,536 records per phase. No artificial handler delays. All 72 phase rows matched the three logs. All 48 audits passed with progress on every partition and 524,292 records per group, or 3,145,752 records verified across the six groups. All projects were removed.

Each target links to all rounds including warm-up. The tables use medians of the three measured rounds. CPU sums Go and JVM CPU time for the backlog phase, including setup and drain. Recovery throughput measures a preloaded backlog with no concurrent publisher.

| Per-partition target | Backlog records/s (range) | Time to drain | CPU seconds | Single-partition polls / polls | Delivery frames | Fetch writes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [2,048 KiB](worker-44ae9d9d15.csv) | 2,952 (2,944–2,988) | 22.194 s | 32.29 | 121 / 132 | 64,296 | 3 |
| [8 KiB](worker-f2e4fc3679.csv) | 7,048 (6,982–7,107) | 9.298 s | 13.51 | 34 / 159 | 27,375 | 40 |
| [2 KiB](worker-6420fab237.csv) | 21,910 (21,377–21,979) | 2.991 s | 4.49 | 27 / 174 | 7,994 | 157 |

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
5. The [Kotlin SDK](../../sdk/kotlin/src/main/kotlin/sidecar/Messaging.kt) waits for all decisions in a delivery frame. A slow handler can delay unrelated partition heads in that frame. This is an additional issue. Returning results earlier cannot create missing partition heads in a single-partition poll.

The [page tests](../../engine/internal/delivery/partition_mix_test.go) confirm that 500 ordered records require 500 frames on one partition and 42 frames across twelve balanced partitions, even if those records are grouped within the page. Sorting an already fetched page cannot improve the single-partition case.

## Loopback evidence

The [simulator harness](../../engine/simulator/poll_mix_test.go) runs isolated one- and three-broker kfake clusters. It launches a separate [engine test](../../engine/poll_mix_test.go) so the consumer uses the engine's pinned client. No additional dependencies. The [30 observations](poll-mix.csv) came from a single run of `go -C engine/simulator test -count=1 -v -run '^TestPollMix$' .`.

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

## Constraints on a fix

- Preserve read-committed isolation, one unresolved attempt per ordered partition, byte and record limits, page deadlines, drain, and prefix-only commits. Retain every polled record until resolved or safely abandoned. Never advance past a failed or unacknowledged head.
- Do not accumulate arbitrary lookahead across polls. Even a few extra pages can be filled by the same hot partition. A second poll under rebalance protection needs its own ownership analysis. An unbounded queue risks both memory exhaustion and late rebalances.
- Avoid a cluster-wide constant chosen from tiny local payloads. Compare request budgets, broker latency, representative compressed batch sizes, skew, assigned partitions, memory and recovery time. A worker must make progress on a backlog while traffic continues.
- If fetch tuning is insufficient, compare fixed replicas and a bounded partition-aware intake design before changing v1. Sending multiple unresolved records from one ordered partition to today's concurrent SDK would break the ordering model. A serial SDK lane would require negotiated delivery semantics and tests for partial failure, unstarted records, cancellation, drain, stale results and replay.

## Next decision

Replay the same backlog with a publisher continuing at 5,000 records/s throughout recovery. Compare the current setting with 8 KiB and 2 KiB in randomized or reversed order, including one hot partition and realistic producer batches. Track time to resume steady lag, worst partition lag, live p99, Fetch writes per second, commit latency and peak memory. Repeat with multiple real brokers, an idle leader and a leader change. Keep the one-fetch limit and broker wait fixed for the first comparison, then vary them separately with bounded memory. Check deadline failures, offset gaps, duplicate effects and orderly handoff before any rollout.

Prefer the largest target that clears the pilot recovery objective within the request and memory budgets. Those budgets are still open. Leave the option confined to the [benchmark build](../../engine/poll_bench.go) until those checks pass. The [regular build](../../engine/poll_policy.go) keeps the existing 2 MiB behavior.
