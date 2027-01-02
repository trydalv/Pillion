# One-worker Kotlin comparison

Run from the repository root in PowerShell with Docker Desktop using Linux containers.

```powershell
.\bench\perf\test.ps1
```

The default smoke test runs one warm-up and three measured rounds of 4,096 small Avro events per phase, with one partition, rotating keys, unordered handlers and no target rate. The script builds the SDK from this checkout, installs the published Maven artifact in a separate Gradle application and starts a disposable single-broker Kafka project. It creates two topics and removes only its own Compose project, volumes and local images on exit. No work credentials or host ports are required.

Look for **Verified both workers**. Keep the matching log and CSV under `bench/perf/build/`. The CSV includes run zero. The summary reports measured minimum, median and maximum records/s and the median of the individual rounds' p99s. Each phase uses a different latency metric. Compare the same row across clients.

## Follow-up runs

```powershell
.\bench\perf\test.ps1 -NativeFirst
.\bench\perf\test.ps1 -Count 65536 -Rate 5000 -Partitions 12
.\bench\perf\test.ps1 -Count 65536 -Rate 5000 -Partitions 12 -Ordering partition
.\bench\perf\test.ps1 -Count 65536 -Rate 5000 -Partitions 12 -Ordering partition -HotKey
.\bench\perf\test.ps1 -Count 65536 -Rate 5000 -Partitions 12 -Ordering key
.\bench\perf\test.ps1 -Count 65536 -Rate 5000 -Partitions 12 -SlowEvery 500 -SlowMs 25
.\bench\perf\test.ps1 -Count 8192 -Partitions 12 -Callers 32
.\bench\perf\test.ps1 -Count 32768 -Rate 1000 -Partitions 12 -Concurrency 64 -Even
.\bench\perf\test.ps1 -Count 262144 -Partitions 12 -Concurrency 64 -Streams 16 -EventBytes 1000
```

Choose rates from pilot measurements. Reverse client order to check for broker warm-up effects. Use 3-10 measured runs and 64-262144 records in multiples of 64. A positive rate schedules bursts of 64 against a monotonic clock. With `-Even` the events come one by one at equal distances instead. `-LingerMs` sets how long the SDK waits to fill a batch. Pacing waits run on the IO dispatcher so the receipt loop can continue. Late submissions retain their original due time. This bounded producer can fall behind. Inspect schedule delay and achieved rate before comparing latencies. With `-Streams`, nobody waits for earlier events. The SDK uses that many streams, and the native producer sends as fast as it can with batches of up to 128 KiB. Without it, both wait after every 64 events, which holds the native producer back. `-EventBytes` adds a text of that length to every event, half of it random. A zero rate timestamps individual submissions as the producer accepts work, so it cannot reveal a growing upstream queue.

With `-Ordering key`, both clients handle one event per key at a time. The events rotate through 256 keys. `-HotKey` gives them all the same key, so they run one after another.

## Concurrency sweep

```powershell
foreach ($n in 8,16,32,64) {
    .\bench\perf\test.ps1 -Count 65536 -Rate 5000 -Concurrency $n
}
```

The benchmark sets the SDK's `concurrency` and the native handler limit to the selected value. The SDK also [keeps up to 64 more events waiting](../../docs/evidence/larger-deliveries.md). Each invocation creates a fresh project. Compare backlog time, frames, CPU, peak memory and concurrent p99 at the same offered rate. Repeat promising settings with `-NativeFirst`. This varies frame size and concurrency together, so it cannot isolate their individual effects.

The [first sweep](../../docs/evidence/worker-benchmark.md#concurrency-sweep) identified 32 and 64 for comparison with the default of eight. Reverse the order, then repeat with an occasional slow handler.

```powershell
foreach ($delayEvery in 0,500) {
    foreach ($n in 64,32,8) {
        .\bench\perf\test.ps1 -Count 65536 -Rate 5000 -Concurrency $n -NativeFirst -SlowEvery $delayEvery -SlowMs 25
    }
}
```

## Partition comparison

Keep concurrency at 64 and compare ordering modes on 12 partitions. Use a delay interval of 503 to move the slow record relative to the 500-record poll and 64-record bursts.

```powershell
foreach ($ordering in 'none','key','partition') {
    foreach ($every in 0,503) {
        .\bench\perf\test.ps1 -Count 65536 -Rate 5000 -Partitions 12 -Ordering $ordering -Concurrency 64 -NativeFirst -SlowEvery $every -SlowMs 25
    }
}
```

For duplex, `undelayed_p99_us` measures actual admission through handler completion for records without an injected wait. The benchmark removes each record's own scheduling delay before computing percentiles. Expect `undelayed_records` of 65,536 for controls and 65,406 with delays. If every handler is delayed, the count is zero and these percentiles are omitted. These aggregate timings cannot identify which partition stalled.

## Ordered fetch comparison

The [poll investigation](../../docs/evidence/ordered-recovery.md) is finished and links its test code. The comparison below remains.

Use Docker for the actual Kotlin SDK comparison. Keep the native client's configuration constant. The only treatment is the Go consumer's per-partition fetch target in KiB.

```powershell
foreach ($kib in 2048,8,2) {
    .\bench\perf\test.ps1 -Count 65536 -Rate 5000 -Partitions 12 -Ordering partition -Concurrency 64 -NativeFirst -PartitionFetchKiB $kib
}
```

Only the performance image builds the Go consumer with the `pollbench` tag. Its local-only probe reads `PARTITION_FETCH_KIB` and adds aggregate counters to the existing loopback metrics endpoint. Normal builds use a fixed 256 KiB limit. No offsets, identifiers or payloads are exported by the probe.

Read the SDK consume and duplex CSV fields together. The duplex marker counts towards these totals.

| Field | Interpretation |
| --- | --- |
| `partition_fetch_kib` | Requested bytes per partition in KiB. A broker can return a larger batch for progress. |
| `fetch_requests` | Successful Kafka Fetch request writes on this consumer, including prefetch and requests that return no records. A request may supply multiple polls. |
| `polls`, `single_polls` | Nonempty polls and the subset containing one partition. |
| `partition_sum` | Sum of distinct partition counts over polls. Divide by polls for the average. |
| `largest_sum` | Sum of the largest partition count in each poll, measured in records. With `-Ordering partition` this is a lower bound on delivery frames, because each partition has one unresolved attempt. |

Compare these fields with measured `delivery_frames`, elapsed time, commits and CPU. Treat changes in sender schedule delay as a confounder. Do not generalize a one-broker setting to multiple leaders or a skewed key distribution.

## Load test at the deployment limits

Run the release sidecar with the packaged Kotlin SDK on three disposable brokers. The sidecar gets the CPU limit, memory limit and `GOMEMLIMIT` of the [deployment template](../../deployment/confluent/worker.yaml). Allow about two minutes per case plus image builds.

```powershell
.\bench\perf\load.ps1 -Runs 3 -Cases typical,extreme,large,broker-loss,leader-loss
```

Each case drains a backlog, then handles steady traffic for a minute. The `broker-loss` case kills the group's coordinator and `leader-loss` kills another broker, both for about 15 seconds. The `quiet` cases send five events per second, so a delayed fetch shows up as latency. Cases ending in `-old` use the settings from before January 2027. Omit `-Cases` to run everything. Consumption uses strict partition order. Add `-Ordering none` to measure it without.

In the `publish` cases the SDK sends an unpaced burst over four streams, then steady traffic. An independent client reads the topic back and compares every event with its receipt. The `both` cases also consume through the same sidecar.

```powershell
.\bench\perf\load.ps1 -Runs 3 -Cases publish,publish-plain,publish-large,publish-max,publish-loss,both,both-loss
```

Results go to `bench/perf/build/<project>/load.csv`. An `oom` outcome is a measurement and does not fail the script. Missing records do. A native producer writes the messages for the consuming cases. See the results for [consuming](../../docs/evidence/pod-limits.md), [publishing](../../docs/evidence/publish-limits.md) and [broker failures](../../docs/evidence/coordinator-loss.md). After a fault, `LATE` lines show when events arrived more than a second late.

## What a round measures

Both arms have a shared budget of two CPUs and 1536 MiB per worker container, with a 768 MiB JVM heap ceiling. Each starts its own JVM. Only the SDK arm also runs the Go process. The broker is outside this budget. The native arm uses Kafka's Java client from Kotlin and the same Avro codec. Both use synthetic writer ID 42, the same integer keys, headers and values, all-ISR acknowledgements, idempotent production, Snappy, 3 ms producer linger, committed reads and explicit commits. Replication factor one provides no redundancy.

- **Publish** runs from the first submission through the last successful receipt. The native producer waits for all futures in each group of 64. The SDK uses streaming publication with its default 5 ms batching timer and a ceiling of 64. Divide records by batches for mean application batch fill. Receipt latency includes encoding and any schedule delay.
- **Consume** starts at the first handler on the backlog and ends after SDK drain or the final native synchronous commit. Startup and first-record decode are excluded. The native reader starts the next record as soon as a handler is free, and commits after each poll of up to 500 records. The engine commits its own safe offsets. Both use up to the selected number of concurrent handlers (default eight) on a single coroutine event loop. Native ordered lanes process each partition sequentially, or each key with `-Ordering key`. Handler latency covers validation and optional suspending delays, excluding decoding and commits. Very short timings truncate to zero microseconds.
- **Duplex** waits for a unique marker to reach the consumer before starting concurrent publication. Throughput counts each event once and ends after both publication and drain. End-to-end latency runs from due time to handler completion. It excludes any later commit and does not measure durable database effects. The marker is excluded from latency and throughput samples. Its commit can contribute to commit counts.

The SDK uses local Prometheus counters for batch, delivery and commit deltas. Divide `delivery_records` by `delivery_frames` for mean records per delivery frame. Both include the duplex marker. `send_total_us` sums engine delivery send intervals including tracing and scheduling, excluding the subsequent wait for handler results. These fields apply to SDK consumption only. Native commit timing surrounds synchronous calls. Tail time runs from last handler completion through drain or commit. CPU time covers the wider phase including setup and shutdown. Peak RSS is a cumulative per-process high-water mark, including earlier rounds and JVM audits. Separate peaks need not coincide.

Every receipt and handler result must succeed. After backlog and duplex, a separate direct-assignment reader compares group offsets with partition ends and checks each new ID, source, key, framing, Avro bytes and per-key publication order. Ordered runs also check handler completion order against Kafka offsets, across all keys within each partition or separately for each key with `-Ordering key`. A duplicate, gap or failed audit invalidates the comparison. This strict check applies to fault-free trials only.

The [verification plan](../../docs/project/VERIFICATION.md#sdk-and-engine-benchmark) covers the remaining failure, observability, multi-worker and sustained-load tests. Do not use smoke results for pod sizing or KEDA thresholds.

## Overnight test

Two pods, each with its own sidecar and application, read one topic with order per key. Every handler publishes a result before its event is done. Meanwhile the script kills brokers, sidecars and applications, restarts them, and freezes them for 25 seconds.

```powershell
.\bench\perf\soak.ps1 -Minutes 10
.\bench\perf\soak.ps1 -Minutes 480
```

An independent Kafka client reads the results all the time. It stops the test if an event is missing, changed or out of order within its key, or if nothing finishes for five minutes. Repeats are allowed and counted. One application runs its handlers on one thread, the other on eight. One event in 100,003 fails three times, which stops the application until Docker starts it again.

Results go to `bench/perf/build/soak-*`. `faults.csv` shows how long each fault held things up and how much memory the sidecars used. The script never stops the second sidecar, so growing memory would show there. Delays depend on what else the machine does, so do not compare them with the benchmarks above.
