# Publishing from many places at once

1 January 2027 · [Guide](../../sdk/README.md#publish-events) · [Raw results](data/many-publishers.csv)

**Decision.** The sidecar works on 32 `publish` calls at a time instead of 4. More calls wait for their turn, up to ten seconds, instead of failing at once. A web service can therefore publish from every request.

## Results

Each caller publishes one small event, waits for the receipt and then sends the next. Middle value of three runs, with one local broker on 4 CPU cores.

| Callers | Events per second with Pillion | Native client | Typical receipt with Pillion | Native client | Slowest 1% with Pillion | Native client |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 219 | 289 | 4.4 ms | 3.4 ms | 7.4 ms | 5.4 ms |
| 4 | 875 | 1,144 | 4.5 ms | 3.4 ms | 7.3 ms | 5.0 ms |
| 32 | 5,097 | 8,959 | 6.0 ms | 3.6 ms | 11.5 ms | 5.0 ms |
| 128 | 5,309 | 34,247 | 23.3 ms | 3.8 ms | 36.1 ms | 5.3 ms |

- **Up to 32 callers**, Pillion adds about 1 to 2.5 ms to a typical receipt.
- **Beyond 32**, calls wait for each other. The rate stays at about 5,300 events per second, while the native client continues to grow.
- **One stream is better for many events.** [`publishAll`](benchmark-comparison.md#as-fast-as-possible) sends them in batches.

**Memory.** With 32 full streams the sidecar peaked at 114 MiB with events of 16 KB, and at 395 MiB with events of 900 KB. The pod template allows 512 MiB. No event was lost, repeated or out of order.

## Safety checks

- `TestManyPublishers` publishes from 400 callers at once on simulated Kafka. No call fails, every event arrives once, and a subscription still opens at once.
- `TestPublisherLimit` holds all 32 places. The next call waits and then fails with a clear error. A call that waits goes ahead when a place becomes free.
- The [SDK test](../../sdk/sample/src/main/kotlin/Lifecycle.kt) makes 200 calls at once on real Kafka.

## Limits

- One machine and one broker with synthetic events. Kafka in a cloud answers more slowly, so fewer events fit through 32 calls.
- Run 0 in the raw results is the warm-up and is left out of the table.
- The memory figures come from one run each.
- A call that fails after waiting has not reached Kafka. It is safe to try again.
