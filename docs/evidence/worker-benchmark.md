# One-worker comparison, 30 December 2026

**A [newer comparison](benchmark-comparison.md) uses the current Kafka client.** This page keeps the earlier runs.

Base commit `44e2138` plus the working-tree [benchmark](../../bench/perf/README.md). The SDK, delivery engine and deployment settings are unchanged. The benchmark uses the existing local registry ID mapping. The Kafka client dependency is confined to the comparison application.

## Local checks

- `docker compose -f bench/compose.yaml -f bench/perf/compose.yaml config --quiet` accepted the combined configuration.
- Both PowerShell scripts parsed successfully. A synthetic log covering both workers, three phases and four rounds yielded a measured median of 11 from values 10, 11 and 12, excluding warm-up 9. Removing an audit or substituting a duplicate phase caused rejection. These are parser fixtures.
- `go -C engine test -count=1 ./...` passed. The dependency checker matched 38 Go entries and eight Kotlin SDK entries using the existing local Maven module. `./sdk/verify.ps1` verified the existing 0.1.0-SNAPSHOT artifact.

## Docker Kafka smoke test passed

The operator ran `.\bench\perf\test.ps1` in PowerShell. Project `perf-346aed32a5` built and ran the SDK first, then native Kotlin on the same broker. Each used one partition, rotating keys, unordered handlers, no simulated delays and no rate target. Each phase processed 4,096 events. The [24 CSV rows](data/worker-346aed32a5.csv) match the log field for field. Both clients passed eight audits each, ending at offset 32,772 per topic including four readiness markers. The groups committed through each observed end. The log confirms project cleanup.

### Measured records per second

Run zero was warm-up. The three columns show the full spread in execution order.

| Phase | Client | Run 1 | Run 2 | Run 3 | Median |
| --- | --- | ---: | ---: | ---: | ---: |
| Publish | SDK + Go | 12,564 | 13,009 | 13,949 | 13,009 |
| Publish | Native | 16,770 | 17,015 | 17,446 | 17,015 |
| Consume backlog | SDK + Go | 14,381 | 16,154 | 19,405 | 16,154 |
| Consume backlog | Native | 181,772 | 320,522 | 469,234 | 320,522 |
| Concurrent | SDK + Go | 10,359 | 11,450 | 13,639 | 11,450 |
| Concurrent | Native | 16,648 | 16,922 | 17,116 | 16,922 |

Concurrent p99 from submission to handler completion fell from 31.401 to 27.885 to 8.923 ms for the SDK, and from 7.215 to 6.929 to 4.357 ms for native. These times exclude subsequent commits. All six throughput series improved every round. Native backlog consumption took just 8.7–22.5 ms, measured from the first handler. Both clients made nine commits per backlog round. The large gap warrants a longer backlog test with separate timings for decode, delivery and acknowledgement before drawing conclusions about the cause.

## Native-first repeat passed

The operator ran `.\bench\perf\test.ps1 -NativeFirst`. Project `perf-abfd9439da` used the same profile in reverse order. All [24 rows](data/worker-abfd9439da.csv) matched the log and all 16 audits passed. Both groups reached offset 32,772 and Compose removed the project.

| Phase | Client | Run 1 | Run 2 | Run 3 | Median records/s |
| --- | --- | ---: | ---: | ---: | ---: |
| Publish | SDK + Go | 12,997 | 13,959 | 14,490 | 13,959 |
| Publish | Native | 15,810 | 16,470 | 16,858 | 16,470 |
| Consume backlog | SDK + Go | 14,449 | 17,336 | 17,586 | 17,336 |
| Consume backlog | Native | 173,310 | 213,581 | 414,315 | 213,581 |
| Concurrent | SDK + Go | 10,017 | 11,543 | 12,723 | 11,543 |
| Concurrent | Native | 16,251 | 16,700 | 17,200 | 16,700 |

Median concurrent rates changed by +0.8% for the SDK and −1.3% for native compared with the first project. Concurrent p99s were 31.774, 30.412 and 13.231 ms for the SDK and 6.734, 5.555 and 4.581 ms for native. Every rate again rose across the three rounds. Two short runs cannot isolate an order effect.

Both clients made nine backlog commits per round. In round two, reported commit time totaled approximately 4.4 ms for the SDK and 6.4 ms for native, compared with elapsed times of 236.3 and 19.2 ms. Commit duration alone cannot explain the gap. The SDK advertises eight in-flight records by default, so 4,096 records require at least 512 delivery frames. Check frame counts and timing before changing concurrency.

## First paced run passed with a timing caveat

The operator ran `.\bench\perf\test.ps1 -Count 65536 -Rate 5000`. Project `perf-d106514b3e` ran SDK first with the same one-partition profile. All [24 phase rows](data/worker-d106514b3e.csv) matched the log. Eight audits per client verified 524,292 records each, including four markers, and both groups committed through the final offset. Cleanup completed.

The target applied to publishing and concurrent traffic in bursts of 64 every 12.8 ms for about 13.1 seconds per phase. Backlog consumption ran without a rate limit. Rounding and the final burst explain small differences from the target.

| Phase | Client | Run 1 | Run 2 | Run 3 | Median records/s |
| --- | --- | ---: | ---: | ---: | ---: |
| Publish | SDK + Go | 5,001 | 5,001 | 5,001 | 5,001 |
| Publish | Native | 5,003 | 5,003 | 5,003 | 5,003 |
| Consume backlog | SDK + Go | 22,874 | 23,515 | 23,694 | 23,515 |
| Consume backlog | Native | 667,646 | 697,950 | 747,209 | 697,950 |
| Concurrent | SDK + Go | 4,998 | 5,001 | 5,000 | 5,000 |
| Concurrent | Native | 5,003 | 5,003 | 5,003 | 5,003 |

Concurrent p99 from scheduled burst to handler completion was 7.924, 7.482 and 7.586 ms for the SDK and 4.264, 4.100 and 4.094 ms for native. Concurrent p99 schedule delay stayed below 0.73 ms for both clients. The native backlog still drained in under 100 ms, so avoid extrapolating its rate.

Each measured SDK backlog used 8,258 delivery frames, averaging 7.94 records out of eight. Both clients committed 132 times. In SDK round two, engine send intervals totaled 96.1 ms and commits approximately 51.3 ms over 2,786.9 ms elapsed. The send counter excludes waiting for handler results. It cannot establish whether acknowledgement round trips, scheduling, serialization or another cost dominates. A full window makes a controlled concurrency sweep worthwhile.

**Exclude standalone SDK receipt latency from comparisons.** Its median round p99 was 17.634 ms versus 5.396 ms for concurrent publication. The original standalone producer could park the same thread needed to receive replies while pacing the next burst. Concurrent publication already ran on a separate dispatcher. The benchmark now moves positive pacing waits to the IO dispatcher. The following repeats include that change.

## Paced repeats after the timing fix

Both Docker runs passed with 65,536 records per phase, 5,000 records/s offered, one partition and eight handlers. All 48 CSV rows matched their logs and all 32 audits passed. Each group reached offset 524,292 per project, including markers. The table shows medians of the three measured rounds. Latencies are medians of per-round p99s in milliseconds.

| Run order and client | Publish receipt | Concurrent receipt | Concurrent handler completion from scheduled time | Concurrent records/s | Backlog records/s |
| --- | ---: | ---: | ---: | ---: | ---: |
| [SDK first](data/worker-284825d35a.csv), SDK | 9.848 | 5.403 | 7.739 | 4,999 | 22,895 |
| SDK first, native | 6.517 | 5.095 | 6.185 | 5,003 | 675,746 |
| [Native first](data/worker-3990b899c1.csv), SDK | 5.060 | 5.301 | 7.647 | 4,999 | 23,335 |
| Native first, native | 3.888 | 3.880 | 4.127 | 5,003 | 620,669 |

The previous 17.634 ms standalone SDK median did not recur. The SDK-first project still had standalone SDK p99s from 4.974 to 10.147 ms and native p99s from 3.980 to 7.375 ms. Timing remains variable. Each measured SDK backlog used 8,258 frames and 132 commits in both orders. The rate cap limits concurrent throughput comparisons, so use backlog drain time and concurrent tail latency to judge the next runs.

## Concurrency sweep

The operator ran the [PowerShell sweep](../../bench/perf/README.md#concurrency-sweep) in ascending order with the SDK first. Each fresh project used one partition, unordered handlers, rotating keys, no artificial delay, 65,536 records per phase and a 5,000 records/s target. All 96 phase rows matched their logs. All 64 audits passed. Each client committed through offset 524,292 per project, including markers, for 4,194,336 records checked overall.

Each setting links to the raw rounds. Rates and p99s are medians across three measured rounds after warm-up. Backlog rates include drain. Concurrent p99 measures scheduled time through handler completion, before commit.

| Handler limit | SDK backlog records/s (range) | Native backlog records/s | SDK frames per backlog | SDK concurrent p99 ms | Native concurrent p99 ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| [8](data/worker-be4c71a19f.csv) | 22,761 (22,507–22,838) | 632,869 | 8,258 | 8.490 | 4.578 |
| [16](data/worker-f3ddfcf3a4.csv) | 44,459 (43,843–44,770) | 702,144 | 4,195 | 6.340 | 4.391 |
| [32](data/worker-99b064a8a8.csv) | 71,969 (70,915–77,158) | 674,145 | 2,098 | 5.914 | 4.368 |
| [64](data/worker-eebaf0e490.csv) | 120,403 (107,571–121,773) | 668,358 | 1,049 | 5.820 | 4.299 |

CPU is the median of the JVM and Go CPU times summed within each SDK round. Peaks are the highest observed process readings across each project, including warm-up and prior audit work. They need not coincide.

| Handler limit | Backlog CPU ms | Concurrent CPU ms | JVM peak MiB | Go peak MiB |
| ---: | ---: | ---: | ---: | ---: |
| 8 | 4,200 | 6,780 | 236.4 | 69.6 |
| 16 | 2,200 | 4,480 | 231.3 | 68.3 |
| 32 | 1,370 | 3,710 | 242.1 | 67.3 |
| 64 | 880 | 3,240 | 225.2 | 67.9 |

Moving from 8 to 64 raised backlog throughput 5.29 times and reduced backlog CPU time by 79%. Every measured SDK backlog still required 132 commits. Fewer delivery frames accompanied the gain. The benchmark couples frame size and handler concurrency, so the contribution of each remains unknown. No consistent increase in peak memory appeared with these small records.

At 64 the worker drained the backlog fastest. Concurrent traffic stayed near the offered rate at all settings. The 0.094 ms median p99 improvement from 32 to 64 was smaller than the variation between rounds at 64 (5.688–6.977 ms). Do not infer a sustained 120,403 records/s capacity or a reliable latency advantage from this test.

## Native-first slow-handler comparison

The operator ran the [second sweep](../../bench/perf/README.md#concurrency-sweep) in descending order, first without delays and then with a 25 ms suspending delay every 500 records. Each project used one partition, unordered processing, 65,536 records per phase and 5,000 records/s offered. All 144 CSV rows matched the logs. All 96 audits passed with 524,292 records per group, or 6,291,504 verified across six projects.

Each row links to the raw rounds. Values are medians of the three measured rounds. Backlog throughput is in records/s. Concurrent p99 runs from scheduled burst to handler completion in milliseconds. CPU is combined JVM and Go CPU time for the SDK backlog.

| Limit | Delay | SDK backlog | Native backlog | SDK p99 | Native p99 | SDK CPU ms |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 8 | [None](data/worker-8178948560.csv) | 23,569 | 580,108 | 7.330 | 4.417 | 4,080 |
| 8 | [25 ms](data/worker-b622c620f7.csv) | 10,827 | 19,310 | 31.963 | 28.993 | 4,030 |
| 32 | [None](data/worker-edcced8b08.csv) | 77,857 | 685,546 | 5.908 | 4.380 | 1,280 |
| 32 | [25 ms](data/worker-f66cb49222.csv) | 15,752 | 19,314 | 30.140 | 28.956 | 1,360 |
| 64 | [None](data/worker-3ce300c41b.csv) | 119,522 | 644,323 | 5.604 | 4.341 | 950 |
| 64 | [25 ms](data/worker-f9344e2d70.csv) | 16,995 | 19,300 | 18.556 | 16.786 | 920 |

At 64 the delayed SDK backlog drained 57% faster than at eight and 8% faster than at 32. Both clients slowed substantially. Each phase injected 131 waits totaling 3.275 seconds if serialized. The interval of 500 matches the configured poll limit. That alignment and the 64-record publication bursts may favor particular settings. This is a deterministic stress case, not a model of a production database.

Only 0.2% of records received a delay. The SDK median round p95 at 64 still rose from 5.127 to 17.998 ms. Other records therefore saw higher latency too. The existing measurements cannot attribute that increase to a particular wait or partition. Each SDK backlog made 132 commits regardless of delay.

Keep the outlier visible. At 64 without delays, SDK concurrent p99s were 5.563, 5.604 and 136.540 ms. The last round also had 126.664 ms p99 scheduling delay. Those percentiles may describe different records. The new benchmark pairs each record's timestamps before sorting to measure admission through completion separately for handlers without an injected delay.

## Twelve partitions and ordering

The operator ran the [partition comparison](../../bench/perf/README.md#partition-comparison) with native first, 64 concurrent handlers, 65,536 records per phase and a 5,000 records/s target. All 96 CSV rows matched their logs. All 64 audits passed, including ordered handler completion checks. All 12 partitions advanced at every audit. Each group reached a combined offset of 524,292, for 4,194,336 verified records across the four projects.

Median of three measured rounds per project. Throughput is in records/s. The last two columns show concurrent p99 in ms, first from scheduled publication to handler completion for all records, then from actual admission to completion for records without an injected delay. The second measure included 65,536 records in controls and 65,406 when delaying every 503rd record by 25 ms.

| Mode and raw data | SDK backlog | Native backlog | SDK concurrent | SDK p99 | SDK undelayed p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| [Unordered](data/worker-e50f2711d4.csv) | 123,927 | 615,167 | 5,001 | 6.095 | 5.684 |
| [Unordered with delays](data/worker-b2a29a13bf.csv) | 17,444 | 20,456 | 5,000 | 19.295 | 18.934 |
| [Partition order](data/worker-309a21bb72.csv) | 3,265 | 680,138 | 5,000 | 8.365 | 8.044 |
| [Partition order with delays](data/worker-f89624b257.csv) | 2,804 | 19,213 | 4,997 | 32.478 | 32.131 |

The ordered worker kept pace with fresh traffic in short trials. It drained an existing backlog much more slowly. A continuously backlogged worker may therefore struggle to recover at the same incoming rate. The elevated undelayed p99 shows the impact extends beyond deliberately delayed records. These aggregate measurements cannot distinguish same-partition waits from cross-partition blocking.

### Why ordered backlog recovery needs investigation

All SDK backlog rounds used 1,049 frames unordered and 64,296 ordered, or 62.47 versus 1.02 records per frame. Ordered concurrent rounds used 9,729–9,985 frames including the marker. The [engine](../../engine/subscribe.go) processes one bounded poll at a time. The [scheduler](../../engine/internal/delivery/page.go) allows only the first unresolved record of each partition to proceed in ordered mode.

The new [Go test](../../engine/internal/delivery/partition_mix_test.go) passed with `go -C engine test -count=1 ./...`. With 500 records, window 64 and immediate successful responses, a single partition takes eight unordered frames or 500 ordered frames. Twelve balanced partitions take 42 ordered frames whether grouped or interleaved within the page.

The observed per-partition backlog counts were 4,608, 5,888, 5,120, 7,936, 4,608, 5,120, 5,376, 5,376, 5,376, 4,864, 6,656 and 4,608. Concatenating those runs in partition order, splitting every 500 records and summing the largest partition count in each page predicts exactly 64,296 ordered frames. This matches the measurement but the logs do not establish the actual poll composition.

### Follow-up measurement

The [ordered recovery investigation](ordered-recovery.md) measured the poll composition directly. The 2 MiB Docker control found 121 single-partition polls out of 132 during backlog recovery in every measured round. For paced delivery every non-marker poll contained all 12 partitions. The observed busiest partition counts predicted every control frame. Keep the SDK default at eight pending further tests.

## Open decisions

Keep the current batch size, scheduling and replica defaults pending the [load and failure matrix](../project/VERIFICATION.md#sdk-and-engine-benchmark). The one-worker test has no production downstream effects, independent collector, continuous lag samples, fault injection, multi-worker handoff or cloud network. It cannot establish the production capacity curve or a KEDA threshold.
