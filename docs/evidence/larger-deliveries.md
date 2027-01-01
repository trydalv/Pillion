# More events per delivery

31 December 2026 · [Earlier comparison](benchmark-comparison.md) · [Faster strict order](ordered-catch-up.md) · [Protocol](../design/PROTOCOL.md)

**Decision.** Let the Kotlin SDK keep up to 64 events waiting behind the running handlers, and return the ones that have not started when it shuts down. With default settings and no strict order, catching up became about 3.6 times faster and steady traffic uses about 34% less CPU. Applications and configuration do not change.

## The problem

By default an application handles 8 events at once. The sidecar sent only those 8 and waited for all their results before it sent more. Every eight events cost a full exchange, and one slow event held up the other seven.

## The change

- The SDK asks for 64 events more than it handles at once, within the same limit of 16 MiB. A free handler starts the next event immediately. Results that are ready go back together.
- On shutdown, events that have not started go back to the sidecar. They do not count as an attempt, and Kafka delivers them again.
- If the sidecar has to end the subscription with an error, it first tells the SDK to start no more events. Another pod can take over the partitions at that moment.
- The sidecar tells the SDK that it can take events back. With an older sidecar, the SDK asks only for as many as it handles at once.
- `subscribeBatch` is unchanged.

## Results

Same test as the [earlier comparison](benchmark-comparison.md): 12 partitions, small events and one local Kafka broker. Before is the version with [faster strict order](ordered-catch-up.md), measured on the same machine and day. Medians, with the lowest and highest round in brackets.

| Any order | Before | After | Native client |
| --- | ---: | ---: | ---: |
| Backlog, 8 at once (default) | 31,140 (29,151–34,919) | 112,807 (91,307–141,061) | 309,839 (217,500–390,089) |
| Backlog, 8 at once, every 503rd event takes 25 ms | 11,509 (11,361–11,596) | 24,979 (22,766–25,001) | 18,168 (17,862–18,268) |
| Backlog, 64 at once | 91,088 (90,555–100,978) | 156,777 (146,329–175,010) | 401,813 (295,640–442,681) |
| Backlog, 64 at once, 5 ms of work per event | 9,720 (8,699–9,817) | 10,951 (10,529–11,125) | 11,067 (10,649–11,353) |
| Publishing and processing together, as fast as possible | 12,157 (11,930–12,401) | 11,724 (11,425–12,111) | 15,751 (15,491–16,020) |

All values are events per second.

These events came in bursts of 64. When they come one by one, the delay is [longer](even-traffic.md).

| Steady traffic, 5,000 events per second, default settings | Before | After | Native client |
| --- | ---: | ---: | ---: |
| Typical time from publishing to processed | 7.1 ms | 6.0 ms | 4.9 ms |
| 99% within | 12.4 ms (11.5–14.2) | 10.1 ms (10.0–11.7) | 6.9 ms (6.6–7.6) |
| CPU cores used, application and sidecar | 0.53 (0.49–0.57) | 0.35 (0.33–0.35) | 0.16 (0.11–0.25) |

| Strict order, backlog | Before | After |
| --- | ---: | ---: |
| 8 at once (default) | 28,667 (26,932–31,592) | 31,317 (28,553–35,408) |
| 64 at once, 5 ms of work per event | 1,398 (1,362–1,425) | 1,410 (1,382–1,429) |

- **With real work, the difference to a native client is almost gone.** Pillion reaches 99% of the native rate with 5 ms of work per event. The native client in that test waits for each group of 64 handlers, and the rounds lasted only half a second. A later repeat with rounds of six seconds and a native client that starts an event whenever a handler is free gave 11,125 against 11,161 events per second ([CSV](data/worker-250c5c15ba.csv)). That client still finishes each group of up to 500 events from Kafka before it takes the next. The [earlier comparison](benchmark-comparison.md) measured 84%.
- **Without any work, the native client is still much faster**, about 2.7 times at default settings. That gap is the cost of the clients themselves.
- **Strict order hardly changes**, because it allows only one unfinished event per partition. The range of the first row overlaps with the one before.
- **Publishing and processing at full speed together became slightly slower** at default settings, by about 4%. The publisher waits for each batch before it sends the next. The sidecar now finishes the events sooner and saves its progress while the next batch is on its way, which slows that batch down. Saving 1.5 ms later brought most of the speed back, but made catching up more than a third slower, so it stays this way. Steady traffic is not affected, and with 64 events at once this case did not become slower.

**How the runs compare.** The speed of the machine changed during the day, also for the native client. The default row was therefore measured on both versions in turns, twice each. The other rows compare runs up to two hours apart, so read small differences there with care. A last safety change, which affects only errors and shutdown, came after most measurements. The rows for the default and for 5 ms of work include it. The version without it, measured in the same turns, processed 108,168 events per second at default settings, so the change did not make it slower.

All 420 checks for missing, repeated, uncommitted or misordered events passed.

| Test | Before | After |
| --- | --- | --- |
| 8 at once (default), measured in turns | [CSV](data/worker-cffae9eff7.csv), [CSV](data/worker-5e2a18a7d4.csv) | [CSV](data/worker-738388309c.csv), [CSV](data/worker-2d1d22d620.csv) |
| 8 at once (default), other runs | [CSV](data/worker-452b612936.csv) | [CSV](data/worker-f4972c565d.csv), [CSV](data/worker-d03895e947.csv), [CSV](data/worker-ea3e74ef10.csv), [CSV](data/worker-3ea5139a90.csv) |
| Every 503rd event takes 25 ms | [CSV](data/worker-695b38285a.csv) | [CSV](data/worker-bc3596ccd1.csv) |
| 64 at once | [CSV](data/worker-4000ea9a63.csv) | [CSV](data/worker-389e61db5c.csv) |
| 64 at once, 5 ms of work | [CSV](data/worker-441ec9f9ff.csv) | [CSV](data/worker-f75cf4242a.csv), [CSV](data/worker-7f63089f4b.csv) |
| Steady traffic | [CSV](data/worker-1c52ef1f8e.csv) | [CSV](data/worker-e09cdf00d4.csv) |
| Strict order, 8 at once | [CSV](data/worker-cd6dd5d2ef.csv) | [CSV](data/worker-bcf2d55684.csv) |
| Strict order, 64 at once, 5 ms of work | Earlier page | [CSV](data/worker-23815bc555.csv) |

## Memory and broker failures

The packaged SDK on three brokers with the release limits of 1 CPU and 512 MiB for the sidecar, 64 events at once and no strict order, three runs per case.

| Case | Peak memory before | Peak memory after | Median time to catch up |
| --- | ---: | ---: | --- |
| Typical, 16 KiB events | 118 MiB | 119 MiB | 3.5 s, before 3.9 s |
| Large, 128 KiB events | 172 MiB | 178 MiB | 2.4 s, before 2.7 s |
| Extremely compressible | 267 MiB | 259 MiB | 3.9 s, before 5.5 s |

Killing the broker that coordinates the group for about 15 seconds paused delivery for a median of 11.1 s, which is within the range of [earlier runs](coordinator-loss.md). All 21 runs passed with nothing missing or delivered twice, and the application never had to reconnect. So did 12 runs in strict order, whose peak memory stayed within 16 MiB of the [previous version](ordered-catch-up.md#memory-and-broker-failures). [Results](data/larger-deliveries-limits.csv)

**The application** needs memory for the waiting events too, up to 16 MiB of event data per subscription. With small events that is little. An application that handles 1 MiB events one at a time now holds up to 16 of them instead of one.

## Safety checks

- `TestReturnUnstarted` and `TestShutdownReturn` stop the application and the sidecar while events wait. Only finished work is committed. The next subscriber receives every other event once and in order, and a returned event does not count as an attempt.
- `TestOrderedHandover` moves partitions between two sidecars and returns events when one of them leaves. All 19,200 events arrived once and in order.
- The SDK's own tests cover a slow event, a failing handler, a drain from either side, an error after a drain and a sidecar that cannot take events back.
- The packaged SDK suite passed in three combinations: both parts new, the new SDK with the 0.1.0-alpha.1 sidecar, and the 0.1.0-alpha.1 SDK with the new sidecar.
- The engine suite and the broker recovery test also passed.

## Limits

- **A slow event still holds up the next group.** The sidecar takes up to 500 events from Kafka at a time and waits for all of them. In the test with an occasional 25 ms event, that cost most of the gain.
- Only `subscribe` in the Kotlin SDK keeps events waiting. Applications that call the gRPC contract directly choose their own window.
- The speed tests used one broker on the same machine and small events, as in the [earlier comparison](benchmark-comparison.md#what-this-does-not-show).
