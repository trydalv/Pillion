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

User ran `./smoke.ps1 -Measure` successfully on Docker Desktop. Each path used one warm-up followed by three measured bursts of 100,000 × 256-byte Avro datums. Echo used 64 records per frame, up to eight frames in flight. The producer used idempotence, all ISR acknowledgements and 5 ms linger on a single local broker. The native consumer verified all measured records after publication. See [captured counters](M1-bursts.txt).

| Mode | Records/s by round | Median records/s | p50 ms | p95 ms | p99 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| loop-echo-batch-64 | 493135 / 525085 / 627599 | 525085 | 0.857 | 1.277 | 1.532 |
| native-confirm | 461524 / 449512 / 573248 | 461524 | 58.473 | 131.931 | 139.657 |
| native-publish-then-drain | 339034 / 347124 / 375467 | 347124 | 232.493 | 241.267 | 242.953 |

Latency columns are medians of round percentiles, not pooled percentiles. Each measured burst took less than 0.30 s. Echo p99 was much lower than in the original short test, but both warm-up and corpus size changed. Kafka confirmation measures submission through asynchronous receipt, including producer queueing. The native producer previously allowed the full burst to queue. Polling started only after producer flush. The drain took 71, 60 and 85 ms respectively. No inference about concurrent consumer latency, sidecar overhead or sustained cloud throughput is warranted.

## Bounded producer comparison (22aeb2e)

The user's Docker run of `./smoke.ps1 -Compare` passed all six paths. [Raw counters](M1-compare.txt) include warm-ups and drain timings. Each Kafka producer delivered three measured bursts of 100,000 records, verified by the Kotlin reader after publishing. These five producer paths cover 1.5 million measured Kafka records. Echo is separate. No application effect, business transaction or concurrent consumption was tested.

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

The user's Docker run of `./smoke.ps1 -Paced` passed all six combinations. [Raw counters](M1-paced.txt) include warm-up. Each path used one warm-up and three measured rounds of 500,000 records at each rate. All nine million measured records passed verification, twelve million including warm-ups. Each 256-byte Avro datum had a synthetic ID and one of 1,024 keys. The Kotlin reader checked schema framing, key, payload, uniqueness and counts against broker offsets.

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

**Next** — Compare both Go read paths as well as the native path. Retain both adapters until consumption, resources and longer runs are characterized.
