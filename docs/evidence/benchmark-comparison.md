# Pillion compared with a native Kafka client

31 December 2026 · [How to run it](../../bench/perf/README.md) · [Earlier results](worker-benchmark.md)

**Update.** The delays below are for events that come in bursts of 64. With evenly spread events Pillion [adds 4 to 5 ms](even-traffic.md). Two changes since then are not in the figures below. Strict order has become [about eight times faster](ordered-catch-up.md), and the SDK now gets [more events per delivery](larger-deliveries.md).

**The native client is faster in every test.** Pillion trades some speed and memory for not having to build commits, retries and shutdown into each application. This page shows how much.

| Question | Answer from this test |
| --- | --- |
| How much delay does it add? | About 2 ms on a typical event and 4 ms at the 99th percentile, at 5,000 events per second |
| Does it matter when handlers do real work? | Less. With 5 ms of work per event, Pillion reaches 84% of the native rate. |
| What does it cost? | About 70 MiB of extra memory, and 0.55 instead of 0.17 CPU cores at 5,000 events per second |
| Where is it weakest? | Catching up on a backlog in strict partition order |

## Setup

Both clients use the same Kotlin application, events, broker and batch size of 64. Pillion runs the packaged SDK and the sidecar. The native side uses the Kafka Java client 4.3.2.

- One Kafka 7.8.0 broker, 12 partitions and small Avro events, on a cloud machine with 4 CPUs and 15 GiB of memory
- The application and the sidecar share 2 CPUs and 1.5 GiB
- Each test ran twice, once with each client first, with a warm-up and three measured rounds. The tests with 5 ms handlers and no ordering used ten rounds.
- Values are medians of all measured rounds. Brackets show the lowest and highest round.

After every phase, a separate reader checked that no event was missing, repeated or uncommitted. All 248 checks passed, over about 15 million events.

## Steady traffic

5,000 events per second, published and processed at the same time, default settings.

| | Pillion | Native |
| --- | ---: | ---: |
| Typical time from publishing to processed | 7.3 ms | 5.6 ms |
| 99% within | 13.3 ms (12.3–14.3) | 9.0 ms (8.3–11.1) |
| CPU cores used | 0.55 | 0.17 |
| Peak memory, application | 258 MiB | 249 MiB |
| Peak memory, sidecar | 68 MiB | None |

## Handlers that take 5 ms

Most handlers call a database or another service. Up to 64 events are handled at once.

| Backlog, events per second | Pillion | Native | Pillion's share |
| --- | ---: | ---: | ---: |
| Any order | 9,158 (8,467–9,546) | 10,864 (10,162–11,160) | 84% |
| Strict partition order | 184 (183–185) | 212 (211–212) | 87% |

Strict order is slow for both clients. They take events in batches of up to 500, and with a backlog a batch often comes from a single partition. Those events must be handled one after the other. A native application that handles partitions independently would be faster than the one measured here.

## As fast as possible

These handlers do nothing, so the tests show the cost of the clients themselves.

| Events per second | Pillion | Native |
| --- | ---: | ---: |
| Publishing | 11,319 (10,900–11,448) | 14,658 (14,612–14,859) |
| Publishing and processing together | 11,715 (11,408–12,458) | 14,589 (14,274–14,841) |
| Backlog, default of 8 at once | 22,634 (20,046–26,905) | 261,960 (216,047–287,753) |
| Backlog, 64 at once | 86,488 (68,640–119,585) | 323,588 (287,751–402,796) |
| Backlog, 64 at once, strict order | 4,572 (4,033–5,117) | 318,351 (279,334–350,847) |

- **Raising concurrency helps.** Going from 8 to 64 made the backlog drain about four times faster. The two runs at 64 differed by about 40%, so treat that figure as approximate.
- **Strict order limits recovery.** Pillion kept up with about 12,200 new events per second in order. After falling behind it processed only 4,572 per second, so it cannot catch up while events keep arriving faster than that. The [cause](ordered-recovery.md#mechanism) is known: with a backlog, almost every delivery carries a single event.

## What this does not show

- **Maximum publishing speed.** Each client sends 64 events and waits for confirmation. A native client that keeps sending is [much faster](throughput.md).
- **Long native backlogs.** The native client finished in under a second, so its backlog rates are rough.
- **Production capacity.** One broker on the same machine, no network between machines, no encryption and small events. [Pod limits](pod-limits.md) covers larger events and three brokers.
- **A comparison with earlier pages.** Those used an older Kafka client, another machine and other settings.

One further run failed before it started because the disk was full. It was repeated after making room and is included above.

## Reproduce

Run from the repository root. Repeat each command with `-NativeFirst`.

```powershell
.\bench\perf\test.ps1 -Count 65536 -Rate 5000 -Partitions 12
.\bench\perf\test.ps1 -Count 5952 -Runs 10 -Partitions 12 -Concurrency 64 -SlowEvery 1 -SlowMs 5
.\bench\perf\test.ps1 -Count 5952 -Partitions 12 -Concurrency 64 -Ordering partition -SlowEvery 1 -SlowMs 5
.\bench\perf\test.ps1 -Count 131072 -Partitions 12
.\bench\perf\test.ps1 -Count 131072 -Partitions 12 -Concurrency 64
.\bench\perf\test.ps1 -Count 131072 -Partitions 12 -Concurrency 64 -Ordering partition
```

| Test | Raw results, Pillion first | Raw results, native first |
| --- | --- | --- |
| Steady traffic | [CSV](data/worker-69d16ad823.csv) | [CSV](data/worker-214b0abe63.csv) |
| 5 ms handlers | [CSV](data/worker-3ca53367ae.csv) | [CSV](data/worker-c9971f33fc.csv) |
| 5 ms handlers, strict order | [CSV](data/worker-623b71cce2.csv) | [CSV](data/worker-7cd9b85ded.csv) |
| Default settings | [CSV](data/worker-8538c65817.csv) | [CSV](data/worker-a52a88379d.csv) |
| 64 at once | [CSV](data/worker-cdc5d488d9.csv) | [CSV](data/worker-84e10695f6.csv) |
| 64 at once, strict order | [CSV](data/worker-20d972edd6.csv) | [CSV](data/worker-e6b1df69dd.csv) |

These runs used the code of 0.1.0-alpha.1 with later build and test tool updates, on Linux through PowerShell in a container. Image builds used local copies of the libraries because of network limits.
