# Throughput at a glance

2 January 2027 · [In the README](../../README.md#how-fast-is-it) · [How to run it](../../bench/perf/README.md) · [Raw results](data/throughput.csv)

**Result.** With handlers that take 5 ms, Pillion is as fast as a native client. When neither has anything else to do, it reaches about a quarter of the native rate for publishing and half for consuming, with events of 1 KB. That is still about 60,000 events per second in one pod. One publishing stream reaches only about 9,400, so use several if you need more.

## Results

Medians in events per second, with the lowest and highest round in brackets. MB/s counts the text in the events, before compression.

### Publishing, as fast as possible

| Event | Client | Events per second | MB/s | Share of native |
| --- | --- | ---: | ---: | ---: |
| 100 B | Native | 385,886 (309,873–453,737) | 39 | 100% |
| | Pillion, 16 streams | 87,345 (76,811–87,751) * | 9 | 23% |
| | Pillion, 4 streams | 36,340 (35,586–38,972) | 4 | 9% |
| 1 KB | Native | 250,338 (183,488–280,887) | 250 | 100% |
| | Pillion, 16 streams | 61,894 (59,957–63,184) | 62 | 25% |
| | Pillion, 8 streams | 44,786 (35,944–52,989) * | 45 | 18% |
| | Pillion, 4 streams | 31,630 (28,418–36,366) | 32 | 13% |
| | Pillion, 1 stream | 9,409 (9,276–9,425) * | 9 | 4% |
| 10 KB | Native | 34,182 (26,521–41,987) | 342 | 100% |
| | Pillion, 16 streams | 17,803 (13,403–20,256) * | 178 | 52% |
| | Pillion, 4 streams | 11,840 (10,807–12,192) | 118 | 35% |

### Consuming a backlog, 64 handlers at once

| Event | Handler | Native | Pillion | Share of native |
| --- | --- | ---: | ---: | ---: |
| 1 KB | Takes 5 ms | 10,703 (10,465–10,966) | 10,526 (10,459–10,703) | 98% |
| 100 B | Does nothing | 210,402 (168,241–231,579) | 89,078 (82,081–94,012) | 42% |
| 1 KB | Does nothing | 142,690 (124,804–183,564) | 71,212 (54,504–94,587) | 50% |
| 10 KB | Does nothing | 28,610 (26,605–31,823) | 28,794 (17,540–35,252) | About the same |

\* One run of three rounds. All other rows have two runs of three rounds.

- **One stream waits.** `publishAll` sends up to 64 events and waits for their receipts before it sends more. Several streams wait side by side. The sidecar works on [32 at a time](many-publishers.md).
- **5 ms of work sets the pace for both.** With 64 handlers, no client can do more than 12,800 events per second.
- **With 10 KB,** most of the time goes into copying and decoding, which both clients have to do. Here the rounds differed much, so the two are about equal.

Why is the share for publishing lower than the 77% on [an earlier page](benchmark-comparison.md#as-fast-as-possible)? There, both clients waited after every 64 events, which held the native client back. Here it sends without waiting.

## Setup

- SDK and sidecar built from commit `c334026`, which has the code of 0.1.0-alpha.6, and the Kafka Java client 4.3.2
- One Kafka 7.8.0 broker without copies, 12 partitions, no order, 256 keys
- One cloud machine with 4 CPUs at 2.8 GHz and 15 GiB of memory. The application and the sidecar together could use 2 CPUs and 1.5 GiB, and the native application the same. Kafka used the rest.
- Avro events with a text of 100, 1,000 or 10,000 characters. Half of it is random and half repeats, so it compresses a little. Both clients use Snappy, wait up to 3 ms to fill a batch and wait until Kafka has stored the event.
- The native client got batches of up to 128 KiB instead of its default of 16, for its best speed. Pillion used its defaults: up to 64 events per batch.
- Each run had its own empty broker, a warm-up and three measured rounds of 262,144 events, or 32,768 for 10 KB and for 5 ms handlers. The runs with 1 and 8 streams had 65,536. Where both clients ran together, the second run had the other client first.

After every phase, a separate reader checked that no event was missing, repeated, changed or uncommitted. All 192 checks passed, over 27.5 million events.

## What this does not show

- **What you get in production.** There was no network between machines, no encryption and no copies on other brokers. Each of them slows both clients down.
- **More pods.** Everything ran in one.
- **The delay at these rates.** Each client ran at its limit. For steady traffic, see [even traffic](even-traffic.md).
- **Exact numbers.** Some rounds of the same test differ by a third or more.

## Reproduce

Run from the repository root, and repeat with `-NativeFirst`. Change `-EventBytes` and `-Streams` for the other rows.

```powershell
.\bench\perf\test.ps1 -Count 262144 -Partitions 12 -Concurrency 64 -Streams 16 -EventBytes 1000
.\bench\perf\test.ps1 -Count 32768 -Partitions 12 -Concurrency 64 -Streams 4 -EventBytes 1000 -SlowEvery 1 -SlowMs 5
```

For these results, a shell script started the same containers with the same settings, because PowerShell was not available. It built the application outside Docker. The PowerShell script itself has not run with the new options yet.
