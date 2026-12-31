# Order per key

31 December 2026 · [Choose an order](../../sdk/README.md#choose-an-order) · [Rules](../design/ARCHITECTURE.md#order-and-throughput) · [Code](../../engine/internal/delivery/page.go)

**Decision.** Add `key` as a third ordering setting. Events with the same key run one at a time, as written, while different keys run at the same time. With 5 ms of work per event and 256 keys, it processed 10,521 events per second, against 1,410 in strict order and 11,125 in any order. The existing settings do not change.

## The problem

Strict order allows one unfinished event per partition. With 12 partitions, at most 12 events run at the same time, however many handlers are free. Many applications do not need order across a whole partition. They need it for events about the same thing, such as one account, and those share a key.

## The change

- The sidecar allows one unfinished event per key in each partition. It reads ahead and mixes partitions, as in [strict order](ordered-catch-up.md).
- Events without a key share one order within their partition, because nothing shows that they are independent. An empty key counts as a key.
- Kafka saves one position per partition. After three failed attempts or a rejection, the sidecar sends nothing more behind the failed event in its partition, because it could not be saved. Up to 64 later events may already wait in the application. They still run and are delivered again. The subscription stops when the running events and the other partitions are done.
- Quarantine is not allowed, because later events with the same key would overtake the rejected one.
- An application can require this order with `requireOrder`. The SDK then refuses a sidecar with a weaker setting before any event is handled.

## Results

Same test as [more events per delivery](larger-deliveries.md), on the same day: 12 partitions, 256 keys, small events and one local Kafka broker. Medians, with the lowest and highest round in brackets.

| Backlog, events per second | Any order | Order per key | Strict order | Native client, order per key |
| --- | ---: | ---: | ---: | ---: |
| 64 at once, 5 ms of work per event | 11,125 (11,056–11,250) | 10,521 (10,410–10,541) | 1,410 (1,382–1,429) | 4,027 (4,012–4,033) |
| 64 at once | 197,583 (152,025–217,055) | 178,912 (142,507–184,205) | 47,194 (45,888–47,783) | 575,974 (568,875–588,368) |
| 8 at once (default) | 80,934 (73,861–88,079) | 78,652 (70,771–95,293) | 31,317 (28,553–35,408) | 366,996 (336,850–388,597) |
| 8 at once, every 503rd event takes 25 ms | 24,979 (22,766–25,001) | 22,354 (21,882–22,430) | Not measured | 23,741 (21,057–24,089) |

| Steady traffic, 5,000 events per second, default settings | Any order | Order per key |
| --- | ---: | ---: |
| Typical time from publishing to processed | 6.0 ms | 6.0 ms |
| 99% within | 10.1 ms (10.0–11.7) | 10.1 ms (9.6–11.3) |
| CPU cores used, application and sidecar | 0.35 (0.33–0.35) | 0.34 (0.33–0.35) |

- **With real work, order per key costs little.** It reaches 95% of the rate without any order and is about 7.5 times as fast as strict order.
- **Without any work, it is only slightly slower than any order**, by about 3% at default settings and 9% with 64 events at once. The ranges overlap in both rows.
- **The native client is slower in the first row** for a reason that has little to do with the client. Each of its polls returns events from one or two partitions, which hold about 21 keys each, so only about that many events run at the same time. The sidecar mixes partitions first. A native application could do the same with its own scheduler. Without order, this native client reached 11,161 events per second.
- **One key for all events is the worst case.** Every event then needs its own exchange with the sidecar. With every seventh handler taking 5 ms, that gave 926 events per second, against 1,332 for the native client. The difference is about 0.3 ms per event.

The speed of the machine [changed during the day](larger-deliveries.md#results). The first three rows were therefore measured directly after each other, except for strict order in the first and third. The other runs took place up to two hours apart, so read small differences there with care.

All 236 checks for missing, repeated, uncommitted or misordered events passed. They compare the order in which handlers finished with the order in Kafka, separately for each key. One of the tests gives every event the same key and makes every seventh handler slower, so that any overlap would show.

| Raw results | Any order | Order per key | Strict order |
| --- | --- | --- | --- |
| 64 at once, 5 ms of work | [CSV](data/worker-250c5c15ba.csv) | [CSV](data/worker-f7436ea2df.csv) | [CSV](data/worker-23815bc555.csv) |
| 64 at once | [CSV](data/worker-fc742aaa14.csv) | [CSV](data/worker-a10ec0a711.csv) | [CSV](data/worker-a064721808.csv) |
| 8 at once (default) | [CSV](data/worker-271e07b7c7.csv) | [CSV](data/worker-8a914b230a.csv) | [CSV](data/worker-bcf2d55684.csv) |
| Every 503rd event takes 25 ms | [CSV](data/worker-bc3596ccd1.csv) | [CSV](data/worker-6a7648cb05.csv) | – |
| Steady traffic | [CSV](data/worker-e09cdf00d4.csv) | [CSV](data/worker-49cd1042c2.csv) | – |
| One key for all events | – | [CSV](data/worker-83943c7b47.csv) | – |
| Earlier run, 64 at once, 5 ms of work | [CSV](data/worker-f75cf4242a.csv) | [CSV](data/worker-766c8fc6dc.csv) | – |
| Earlier run, 64 at once | [CSV](data/worker-389e61db5c.csv) | [CSV](data/worker-2e3b0e3199.csv) | – |
| Earlier run, 8 at once | [CSV](data/worker-738388309c.csv) | [CSV](data/worker-dbb9166635.csv) | – |

## Memory and broker failures

The packaged SDK on three brokers with the release limits of 1 CPU and 512 MiB, 64 events at once, three runs per case. [Results](data/order-per-key-limits.csv)

| Peak memory of the sidecar | Any order | Order per key | Strict order |
| --- | ---: | ---: | ---: |
| Typical, 16 KiB events | 119 MiB | 163 MiB | 153 MiB |
| Large, 128 KiB events | 178 MiB | 179 MiB | 161 MiB |
| Extremely compressible | 259 MiB | 311 MiB | 289 MiB |
| Broker failure, 16 KiB events | 111 MiB | 159 MiB | 150 MiB |

Killing the broker that coordinates the group for about 15 seconds paused delivery for a median of 11.5 s, as with the [other settings](larger-deliveries.md#memory-and-broker-failures). All 12 runs in order per key passed with nothing missing or delivered twice, and the application never had to reconnect. The other two columns come from the [previous change](larger-deliveries.md#memory-and-broker-failures).

## Safety checks

The first three tests use simulated Kafka.

- `TestFailedKey` lets one key fail three times while another is slow. Earlier events are saved, other keys go on during the retries, and the sidecar sends nothing more behind the failed event after that. After a restart, everything from the failed event on arrives again in order.
- `TestStoppedKey` stops a subscription normally while one key has more waiting. Nothing is lost, and the finished events behind that key arrive again.
- `TestKeyedHandover` moves partitions between two sidecars under load. `TestMixedHandover` does the same with one sidecar in strict order and one in order per key, as during a rollout. All 19,200 events arrived once and in order per key, and no key was unfinished in both sidecars at once.
- `TestRandomPrefix` checks random mixes of keys, finishing orders, retries, returned events and failures. The saved position never passes an unfinished event, and nothing is sent behind a failed one.
- The engine suite, the broker recovery test and the packaged SDK suite also passed on real Kafka. They use only the other two settings. Order per key ran on real Kafka in the speed, memory and broker failure tests above.

## Limits

- **A key must stay in its partition.** Adding partitions to a topic can move a key, and its new events can then run before older ones that still wait.
- **The gain needs many handlers and many keys.** One key still runs one event at a time, so with 5 ms of work and a fifth of the events in one key, the limit is 1,000 events per second. The default of 8 handlers limits every setting to 1,600.
- **More repeats.** Events of other keys that finished behind an unfinished one are delivered again after a failure, and also after a normal shutdown or rollout. That does not happen in strict order.
- **A slow key holds up the next group.** The sidecar takes up to 500 events from Kafka at a time and waits for all of them.
- **Memory** is used as in strict order, for reading about 16 MiB ahead.
