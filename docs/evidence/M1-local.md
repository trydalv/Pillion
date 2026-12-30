# M1 first local run · 2026-12-27

Windows amd64, AMD Ryzen 5 7500X3D, Go 1.27.5. Commands and parameters for the [local harness](../../bench/README.md) are tracked alongside its source.

| Check | Result |
| --- | --- |
| `go test -v -bench . -benchmem .` in `bench/fixture` | Passed. One 256-byte fixture generation run measured 85.91 ns/op and 0 allocations/op. Encoder only. |
| `go vet .` in `bench/fixture` | Passed |
| Independent Node varint scan of generator stdout | Verified all 10,000 IDs and frame boundaries in the 2,560,000-byte default corpus |
| `docker compose --profile run config -q` in `bench` | Passed |
| `docker compose build bench` | Passed in the user terminal at fc31a4a. The managed session cannot access the Docker engine. |

Default fixture SHA-256: `47a87e5ffdc9bd9eb49c820e448bff6d99e59855ec7ac9358476270e0fef7ee6`.

## First Docker smoke test (fc31a4a)

PowerShell transcript from the user's terminal reported both checks passed. The Kotlin and Go executables built, the single Kafka broker and Schema Registry were healthy, and the native run exited successfully after checking the received IDs, keys, schema prefix and payloads. The transcript omitted the final native timing lines. Do not infer Kafka throughput from this run.

| Path | Records | Avro bytes | Batch | Records/s | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Kotlin ↔ Go gRPC echo | 10,000 | 256 | 64 | 40,455 | 4.581 ms | 129.117 ms | 133.576 ms |

This short cold run includes initial stream setup and echo verification. It contains no Kafka traffic. It cannot establish sustained capacity or attribute the high tail to any particular cause.

## Warm burst results (dd7d0d3)

User ran `./smoke.ps1 -Measure` successfully on Docker Desktop. Each path used one warm-up followed by three measured bursts of 100,000 × 256-byte Avro datums. Echo used 64 records per frame, up to eight frames in flight. The producer used idempotence, all ISR acknowledgements and 5 ms linger on a single local broker. The native consumer verified all measured records after publication. See [captured counters](data/M1-bursts.txt).

| Mode | Records/s by round | Median records/s | p50 ms | p95 ms | p99 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| loop-echo-batch-64 | 493135 / 525085 / 627599 | 525085 | 0.857 | 1.277 | 1.532 |
| native-confirm | 461524 / 449512 / 573248 | 461524 | 58.473 | 131.931 | 139.657 |
| native-publish-then-drain | 339034 / 347124 / 375467 | 347124 | 232.493 | 241.267 | 242.953 |

Latency columns are medians of round percentiles, not pooled percentiles. Each measured burst took less than 0.30 s. Echo p99 was much lower than in the original short test, but both warm-up and corpus size changed. Kafka confirmation measures submission through asynchronous receipt, including producer queueing. The native producer previously allowed the full burst to queue. Polling started only after producer flush. The drain took 71, 60 and 85 ms respectively. No inference about concurrent consumer latency, sidecar overhead or sustained cloud throughput is warranted.

## Bounded producer comparison (22aeb2e)

The user's Docker run of `./smoke.ps1 -Compare` passed all six paths. [Raw counters](data/M1-compare.txt) include warm-ups and drain timings. Each Kafka producer delivered three measured bursts of 100,000 records, verified by the Kotlin reader after publishing. These five producer paths cover 1.5 million measured Kafka records. Echo is separate. No application effect, business transaction or concurrent consumption was tested.

| Mode | Records/s by round | Median records/s | p50 ms | p95 ms | p99 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| loop-echo-batch-64 | 458087 / 429350 / 433189 | 433189 | 1.015 | 1.571 | 2.112 |
| native-confirm | 541849 / 305820 / 261529 | 305820 | 20.215 | 53.954 | 65.230 |
| franz-direct-confirm | 423894 / 500195 / 544241 | 500195 | 13.247 | 33.754 | 40.791 |
| franz-confirm | 450351 / 393606 / 346666 | 393606 | 19.337 | 27.665 | 30.139 |
| confluent-direct-confirm | 260289 / 287502 / 272191 | 272191 | 27.001 | 59.835 | 63.964 |
| confluent-confirm | 228827 / 220522 / 189589 | 220522 | 37.191 | 49.130 | 51.839 |

Each latency column is the median of the three round percentiles. Configuration was 256-byte Avro data, six partitions, 1,024 keys, no compression, 16 KiB target Kafka batches, 5 ms linger and an 8,192-record producer window. Kotlin sent 64 records per gRPC frame. Direct timings end at individual delivery callbacks. Streaming timings end at ordered frame confirmations. Both exclude waiting for admission.

The franz-go streaming median was 78.5% higher than confluent-kafka-go. Relative to each client's direct median, streaming was 21.3% lower for franz-go and 19.0% lower for confluent-kafka-go. These gaps include batching and differences in timing and runtime. All samples lasted under 0.53 seconds. Fixed execution order, variation across samples and the local single broker limit interpretation. Prefer franz-go for the next prototype while retaining both adapters until sustained load, consumer behaviour, resources and cloud compatibility are tested.

## Paced publication with a Kotlin verifier (454c138)

The user's Docker run of `./smoke.ps1 -Paced` passed all six combinations. [Raw counters](data/M1-paced.txt) include warm-up. Each path used one warm-up and three measured rounds of 500,000 records at each rate. All nine million measured records passed verification, twelve million including warm-ups. Each 256-byte Avro datum had a synthetic ID and one of 1,024 keys. The Kotlin reader checked schema framing, key, payload, uniqueness and counts against broker offsets.

| Publisher | Target/s | Verified/s | Confirmation p99 ms | Verified p50 ms | Verified p95 ms | Verified p99 ms | Peak outstanding |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| native | 50000 | 49994 | 8.267 | 4.366 | 7.232 | 8.973 | 1077 |
| franz | 50000 | 49982 | 15.367 | 4.523 | 8.566 | 14.849 | 1683 |
| confluent | 50000 | 49954 | 28.941 | 4.705 | 12.350 | 25.178 | 1981 |
| native | 100000 | 99977 | 4.493 | 2.822 | 4.433 | 4.924 | 895 |
| franz | 100000 | 99915 | 20.709 | 2.873 | 11.205 | 21.239 | 2892 |
| confluent | 100000 | 99871 | 118.053 | 5.146 | 73.669 | 94.851 | 9208 |

Each value is the median across three rounds. Verification measures scheduled submission through Kotlin payload checking. Confirmation includes ordered frame receipts for Go. A record can reach the consumer before its confirmation returns. The outstanding count samples scheduled minus verified records, including work awaiting admission.

All paths kept within 0.2% of the offered rate. At 100k/s franz-go verified p99 ranged from 15.475 to 23.022 ms. Confluent ranged from 5.673 to 231.774 ms and peaked at 21,401 outstanding records in its second round. Native Kotlin ranged from 4.919 to 5.703 ms. The paced results favour franz-go among Go publishers, with native Kotlin setting the latency baseline. The cause of the spikes remains unknown. Rounds lasted about 5 or 10 seconds. No sustained capacity, broker lag or cloud performance conclusion follows.

## Full streaming path (c3fc419)

The user's Docker Desktop run of `./smoke.ps1 -FullPath` passed all record checks. [Raw counters](data/M1-fullpath.txt) include warm-ups. Native Kotlin used JVM Kafka clients. Each Go variant used the same client for production and manual consumption, with gRPC between Go and Kotlin in both directions. Three 500,000-record samples per combination, nine million measured and three million warm-up records in total. The benchmark verified payloads, keys, schema framing, counts and uniqueness. It did not exercise commits or rebalances.

| Path | Target/s | Verified/s | p50 ms | p95 ms | p99 ms | Confirmation p99 ms | Peak outstanding | CPU µs/record | Peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| native | 50000 | 49994 | 4.308 | 7.061 | 7.581 | 7.169 | 608 | 3.32 | 779.2 |
| franz | 50000 | 49982 | 4.713 | 7.783 | 8.525 | 7.883 | 754 | 18.34 | 746.9 |
| confluent | 50000 | 49967 | 4.9 | 7.323 | 8.041 | 7.705 | 1213 | 20.51 | 781.9 |
| native | 100000 | 99750 | 3.174 | 5.277 | 12.301 | 10.597 | 2180 | 6.04 | 753.4 |
| franz | 100000 | 99632 | 19.658 | 99.924 | 146.143 | 138.661 | 16135 | 28.19 | 727.5 |
| confluent | 100000 | 75273 | 1124.88 | 1644.101 | 1683.027 | 1689.226 | 154517 | 36.15 | 793.7 |

All figures except memory are medians of round statistics. Latency runs from scheduled time to Kotlin verification unless labelled confirmation. Peak outstanding includes work awaiting submission. CPU is cgroup microseconds divided by records. Memory is the highest container peak, including test fixtures, JVM and Go where present, excluding Kafka and registry. Do not use these numbers to set Go pod limits.

At 50k/s both Go paths stayed close to target. At 100k/s franz-go finished close to target but verified p99 ranged from 96.7 to 157.9 ms. Confluent Go fell behind in all three rounds and eventually drained. Its worst peak was 178,990 scheduled records outstanding. The harness checks data integrity, so the success message does not mean either path satisfied a latency objective.

### M1 decision

Use **franz-go for the prototype**. It was cheaper per verified record than Confluent Go at both rates and had more throughput headroom in this configuration. Retain both benchmark adapters. The native implementation had substantially lower CPU and p99 at 100k/s. No measured advantage justifies a universal migration. These are local, short, single-broker runs with no production SLO supplied.

Start experiments at 64 records per gRPC frame, 8,192 maximum unconfirmed records, 16 KiB Kafka batches and 5 ms producer linger. These are reproducible test settings, not production defaults. Require a byte ceiling and maximum frame wait before applying this to variable-rate traffic.

## Read batch diagnostic (c750b96)

The user's `./smoke.ps1 -Diagnose` run on 2026-12-27 completed three franz-go trials at 100,000 scheduled records/s. Each trial used 64-record publish frames and one warm-up followed by three measured rounds of 500,000 records each. [Raw counters](data/M1-diagnostic.txt) cover 4.5 million measured records and 1.5 million warm-up records. All passed the verifier.

| Trial | Read batch | Verified/s | Total p99 ms | Schedule to admission p99 ms | Admission to verification p99 ms | Go CPU µs/record | Go peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 64 | 81045 | 1109.259 | 977.227 | 200.735 | 16.52 | 40.2 |
| 2 | 256 | 82989 | 1163.562 | 981.162 | 306.35 | 16.94 | 62.0 |
| 3 | 64 | 95966 | 1192.591 | 770.19 | 203.632 | 16.32 | 62.0 |

Values are medians of round statistics except peak RSS, which is the process high-water mark. The Go process runs the producer, consumer and gRPC service and excludes the JVM. CPU cost ranges from 14.7 to 17.86 µs/record across measured rounds. At 100,000 records/s this implies roughly 1.5–1.8 CPU cores for Go alone if per-record cost holds. This extrapolation is a planning input, not an observed Kubernetes request. Measure again with realistic resource limits, schema handling, TLS and application work.

**Decision** — Keep 64 as the baseline and retain franz-go for prototyping. The 256-record trial falls between the two controls on both throughput and total p99. Control variation exceeds the apparent batch effect. The earlier full-path 99,632/s median did not repeat reliably. Treat 100k/s per pod as unqualified. The 50k/s result is a reference point for future tests, not an SLO.

In the slowest measured round (first control, sample 2), throughput dropped to 55,190/s with a total p99 of 4,019.917 ms. Schedule-to-admission p99 reached 3,940.277 ms. This is cumulative lateness relative to intended send time. It includes waiting for the end of the 64-record group, scheduling, earlier work and waiting for space in the outstanding window. A slow downstream path can delay later admissions. These independent percentiles must not be added or subtracted. The 321,952 peak outstanding count includes scheduled but unsubmitted records and is not Kafka consumer lag.

## Consumer group scaling and crash recovery (b03fe34)

On 2026-12-27 the user ran `./scale.ps1 -IncludeCrash` in Docker Desktop. [Trial counters and partition transitions](data/M1-scale.txt) cover 2,400,000 unique events across five independent local topics. Within each trial, 480,000 Avro records were paced at 100,000 records/s across 12 partitions. Each worker ran a Go consumer and Kotlin verifier. A separate Kotlin producer fed the broker. Unlike the full-path test, these trials measured consumer scaling with real group assignment and an explicit processing ACK and commit per poll.

| Workers | Partitions each | Records each | Verified/s | p50 ms | p99 ms | All commits observed ms |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 12 | 480,000 | 99,937 | 8 | 151 | 4,810 |
| 2 | 6 | 240,000 | 99,937 | 6 | 601 | 4,808 |
| 4 | 3 | 120,000 | 99,958 | 5 | 370 | 4,806 |
| 6 | 2 | 80,000 | 99,916 | 6 | 841 | 4,806 |

Every normal run preserved per-partition order and had zero missing or duplicate IDs. The four-worker trial sustained approximately 25,000 records/s per worker for the 4.8-second burst. The producer capped aggregate demand. One run per setting, shared desktop resources and equal partition load cannot establish maximum capacity or an optimal replica count. The p99 results do not demonstrate a latency benefit from adding workers.

**Crash trial.** One worker exited after writing the ledger and before acknowledging its batch. The three survivors took partitions 1, 5 and 9, one each, leaving four partitions per survivor. The workers recorded 480,120 attempts for 480,000 unique IDs. No omissions occurred. The last duplicate arrived 17.403 seconds after the crash marker. All offsets reached 40,000 per partition by 19.905 seconds from trial start. The maximum lag sampled after publication was 60,040 records. Neither time is a direct measurement of Kafka rebalance duration. Crash recovery verified eventual delivery and duplicates, not exactly-once business effects or ordering across failure.

**Decision.** Continue with franz-go and one stable group per logical subscription. Keep the sidecar and application in the same scaling unit. Require handlers to tolerate replay. Treat four workers as a candidate test configuration, not a fixed default. KEDA was not involved. Every group was stable before publication and the crash experiment removed a member without replacing it. Validate scale-out under sustained backlog and scale-in during processing separately in staging. Size the warm replica floor for short bursts.

**Next** — Separate sender lateness from time spent acquiring credits and submitting frames. Check JVM pauses and runtime throttling, and use a contemporaneous native control before assigning a cause. Agree on required per-pod rate, acceptable p99 and pod resource limits with a pilot owner before freezing the API.
