# Publishing at the pod limits

30 December 2026 · [Reproduction](../../bench/perf/README.md#load-test-at-the-deployment-limits) · [Before](data/publish-limits-before.csv) and [after](data/publish-limits-after.csv) the change

**Decision.** Limit record batches to 1 MiB and report an event that Kafka refuses for its size as rejected. Keep the other publishing defaults. The earlier 2 MiB batches exceeded the default broker limit, so every event in such a batch failed.

The packaged Kotlin SDK published synthetic messages over four streams to three disposable brokers on one Linux host. The sidecar had 1 CPU and 512 MiB. An independent client read each topic back and compared every event with its receipt. These are not production limits.

## The batch limit

`TestBatchLimit` sends incompressible events to one partition of a real broker.

| Events | 2 MiB batches | 1 MiB batches |
| --- | --- | --- |
| 128 of 16 KiB with one key | All unknown | All published |
| 4 of 900 KB | All unknown | All published |
| 1 just under 1 MiB | Unknown | Rejected with `EVENT_TOO_LARGE` |

In the load test before the change, 149 of 812 events of 900 KB had an unknown receipt and none of those were in Kafka. Compressible events are less likely to be affected, because the broker checks the compressed size.

## After the change

Highest value of three completed runs, except where a range is given:

| Case | Peak process memory | 99% of receipts within | Longest stall |
| --- | ---: | ---: | ---: |
| Typical, 16 KiB, 300 per second | 53 MiB | 41 ms | 40 ms |
| Incompressible, 16 KiB, 300 per second | 55 MiB | 33 ms | 33 ms |
| Large, 128 KiB, 40 per second | 112 MiB | 22 ms | 51 ms |
| Near the limit, 900 KB, 5 per second | 109 MiB | 38 ms | 258 ms |
| Publishing and consuming | 99 MiB | 49 ms | 69 ms |
| Broker killed for about 15 seconds | 55 MiB | 9.9 s | 7.4 to 8.9 s |
| Same, publishing and consuming | 91 MiB | 14.5 s | 7.4 to 12.1 s |

Each run started with an unpaced burst. The steady minute gives the receipt times and stalls. In the 21 completed runs no published event was missing, repeated or out of order, and no receipt was unknown.

One further run failed. All three brokers stopped during a case without fault injection and could not be started again. Topics from earlier cases had accumulated, so a full disk is the likely cause, but the broker logs were not kept. The script now deletes each topic after its case and keeps broker logs on failure. The case passed in three other runs.

## Limits of the test

- A longer outage than about 15 seconds can exceed the delivery timeout and produce unknown receipts. The slowest receipt took 15.1 seconds, close to that limit.
- A topic or broker with a lower message limit than the Kafka default still refuses full batches. Every event in a refused batch is then rejected, including small ones.
- One host ran the brokers, sidecar and worker. The steady rates are not a capacity limit.
