# Delay when events come one by one

1 January 2027 · [Full comparison](benchmark-comparison.md) · [How to run it](../../bench/perf/README.md)

**Decision.** `publishAll` now waits 1 ms instead of 5 to collect events. When events come evenly spread, Pillion adds about **4 to 5 ms** to a typical event instead of 7. Our earlier tests sent events in bursts of 64, which hid this wait.

## Results

Time from publishing until the handler is done, with handlers that do nothing. Typical event, with the 99th percentile in brackets.

| Traffic | Waiting 5 ms, before | Waiting 1 ms, now | Native client |
| --- | ---: | ---: | ---: |
| 1,000 per second, evenly spread | 8.5 to 9.4 ms (15 ms) | 6.3 to 6.9 ms (11 ms) | 2.4 to 2.5 ms (5 ms) |
| 5,000 per second, evenly spread | 9.2 ms (15 ms) | 7.1 ms (12 ms) | 2.1 to 2.2 ms (5 ms) |
| 1,000 per second, bursts of 64 | 5.4 ms (9 ms) | Not measured | 4.9 ms (7 ms) |
| 5,000 per second, bursts of 64 | 5.2 ms (8 ms) | 5.1 ms (10 ms) | 4.2 to 4.5 ms (6 to 7 ms) |

## Why

`publishAll` collected events for up to 5 ms before it sent them, and sends the next batch when the receipts for the last one are back. The sidecar then waits up to 3 ms more so that Kafka gets fewer and larger writes. A burst of 64 fills a batch at once, so the first wait never showed.

- **Waiting 1 ms** brought a typical event down by 2 to 3 ms. Publishing as fast as possible did not change much: 14,778 events per second instead of 14,975. At 5,000 evenly spread events per second the application and the sidecar together used 0.44 CPU cores instead of 0.42.
- **Setting `lingerMillis` to 0 sends every event on its own** and waits for its receipt before the next. That is slow, so use at least 1.

`publish` sends one event at once without the first wait. [Publishing from many places](many-publishers.md) has its figures.

## Processor use

CPU cores for the application and the sidecar together, in the same runs. Typical round, with the lowest and highest in brackets.

| Traffic | Pillion | Native client | Ratio |
| --- | ---: | ---: | ---: |
| 1,000 per second, evenly spread | 0.35 (0.31–0.36) | 0.11 (0.10–0.17) | 3.3 |
| 5,000 per second, evenly spread | 0.44 (0.43–0.46) | 0.24 (0.22–0.35) | 1.8 |
| 5,000 per second, bursts of 64 | 0.24 (0.23–0.26) | 0.10 (0.08–0.22) | 2.5 |
| 5,000 per second, bursts of 64, [8 handlers instead of 64](larger-deliveries.md#results) | 0.35 (0.33–0.35) | 0.16 (0.11–0.25) | 2.2 |

The shorter wait has a price at a low rate. With 1,000 evenly spread events per second, Pillion used 0.26 cores while it waited 5 ms, and 0.35 with 1 ms, because the same events went out in about 6,100 batches instead of 3,400. `lingerMillis = 5` brings that back.

## Handlers on several threads

An SDK test runs eight handlers that block their threads at the same moment, and then sends 2,000 events through them. Each event was handled once and had one result. In the [overnight test](overnight.md), one of the two applications ran its handlers on eight threads, and order per key held.

## How it was measured

- Setup as in the [full comparison](benchmark-comparison.md#setup), on one machine with one local broker: 12 partitions, up to 64 events at once, no order
- Medians of three rounds after a warm-up. The evenly spread tests ran twice, once with each client first. Two values show the two runs where they differ.
- A separate reader found no event missing, repeated or uncommitted in any round.
- The native producer also waits up to 3 ms to collect events, like the sidecar.

| Test | Raw results |
| --- | --- |
| 1,000 per second, evenly spread | [CSV](data/worker-faf5daa664.csv), [CSV](data/worker-4ca7124a41.csv) |
| 5,000 per second, evenly spread | [CSV](data/worker-cc9e82aae7.csv), [CSV](data/worker-17d0b39e7c.csv) |
| Bursts of 64 | [1,000 per second](data/worker-ca227211a6.csv), [5,000 per second](data/worker-d89e55b3e0.csv) |
| Bursts of 64, waiting 1 ms | [5,000 per second](data/worker-9c5225ad01.csv) |
| Evenly spread, waiting 1 ms | [1,000 per second](data/worker-3808f55ea6.csv), [1,000 per second](data/worker-e1cccb3f63.csv), [5,000 per second](data/worker-0ad302e9a0.csv), [5,000 per second](data/worker-3f0834dee6.csv) |
| As fast as possible | [waiting 1 ms](data/worker-e77ebf1776.csv), [waiting 5 ms](data/worker-f47691ccd9.csv) |
