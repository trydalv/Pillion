# Faster catch-up in strict order

31 December 2026 · [Cause](ordered-recovery.md#mechanism) · [Earlier comparison](benchmark-comparison.md) · [Code](../../engine/lookahead.go)

**Decision.** For strictly ordered subscriptions, read a little ahead and mix partitions, so that several partitions are processed at the same time while catching up. This made catching up about eight times faster in these tests. Applications and configuration do not change.

**Update.** [Order per key](order-per-key.md) reads ahead in the same way.

## The problem

Strict order allows one unfinished event per partition, so the work can only run in parallel across partitions. The Kafka library returns events from one partition until it has no more of them. With a backlog, almost every batch came from a single partition, and its events were processed one by one.

## The change

- The sidecar keeps events that have already arrived in memory, up to about 16 MiB, and takes one from each partition in turn.
- When Kafka moves a partition to another pod, its waiting events are dropped before the move. They were never delivered or committed, so the new owner reads them again.
- Unordered subscriptions are unchanged.

## Results

Same test as the [earlier comparison](benchmark-comparison.md): 12 partitions, 64 events at once, strict order, one local Kafka broker. Medians of six rounds, with the lowest and highest in brackets.

| Backlog, events per second | Before | After | Native client, same day |
| --- | ---: | ---: | ---: |
| 5 ms of work per event | 184 (183–185) | 1,398 (1,362–1,425) | 214 (213–214) |
| No work | 4,572 (4,033–5,117) | 39,796 (35,258–41,433) | 479,768 (396,936–506,563) |

- **Little is left to gain with 5 ms of work.** The busiest partition holds 721 events that must run one after another. The sidecar needed about 724 deliveries for the whole backlog, down from 5,387.
- **The native client in this test also processes one partition at a time.** One that handles partitions in parallel would reach a similar rate with 5 ms of work, and a higher one with no work.
- **The machine was faster on the second day.** The native client's rate with no work rose by half, so part of Pillion's gain in that row comes from the machine. With 5 ms of work the native rate hardly changed.
- The sidecar's peak memory in these runs rose from 79 to 97 MiB.

All 64 checks for missing, repeated, uncommitted or misordered events passed.

| Test | Raw results, Pillion first | Raw results, native first |
| --- | --- | --- |
| 5 ms of work | [CSV](data/worker-c664f00a10.csv) | [CSV](data/worker-8c83f5eade.csv) |
| No work | [CSV](data/worker-5ffc6a7642.csv) | [CSV](data/worker-54a1a8bb65.csv) |

## Memory and broker failures

The packaged SDK on three brokers with the release limits of 1 CPU and 512 MiB, three runs per case. Before is the [previous test of the same cases](coordinator-loss.md). [Results](data/ordered-catch-up-limits.csv)

| Case | Peak memory before | Peak memory after | Median time to catch up |
| --- | ---: | ---: | --- |
| Typical, 16 KiB events | 103 MiB | 147 MiB | 6.1 s, before 10.0 s |
| Large, 128 KiB events | 166 MiB | 145 MiB | 2.9 s, before 4.1 s |
| Extremely compressible | 245 MiB | 284 MiB | 9.3 s, before 20.6 s |

Killing a broker for about 15 seconds paused delivery for a median of 10.8 s if it coordinated the group and 5.6 s otherwise. That is within the range of earlier runs. All 18 runs passed with nothing missing or delivered twice, and the application never had to reconnect.

The engine suite, the broker recovery test and the packaged SDK suite also passed.

## Safety checks

- `TestOrderedHandover` runs two sidecars on one backlog. The second joins, takes over eight partitions and leaves again. Every event arrived once and in order. The test fails if waiting events are kept after a move.
- `TestLookahead` checks the turns, the dropping and that an offset is never accepted twice.
- `TestLookaheadDropBetweenPages` checks that Kafka can take a partition away while the sidecar decides whether to wait for new events. The first hosted run found unsafe access to shared memory there, which is fixed. It did not lose, repeat or reorder any event.

## Limits

- One very busy partition still sets the pace. Its events must run one after another.
- **Memory.** Every strictly ordered subscription with a backlog can use this extra memory. Allow for it when a pod has several.
- Events in one partition can wait behind up to a page of 500 events, as before.
