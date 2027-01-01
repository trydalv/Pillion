# Start faster on quiet topics

1 January 2027 · [First trial](fresh-look.md#slow-start-on-quiet-topics) · [Code](../../engine/subscribe.go)

**Decision.** Kafka may hold a request for new events for 500 ms instead of 5 seconds. Kafka's own Java client uses the same value.

**Why.** When a pod takes over partitions, its request to the same broker is often already under way. It can ask for the new partitions only after Kafka has answered. On a quiet topic that took the full 5 seconds. Busy topics did not have this delay, because Kafka answers as soon as there is an event.

| | 5 seconds, before | 500 ms, now |
| --- | ---: | ---: |
| First event after a restart, when only some partitions have a saved position. Six rounds on real Kafka. | 8,019 to 8,040 ms | 3,525 to 3,542 ms |
| First events after another pod has left. Six rounds on real Kafka. | 5,005 to 5,012 ms | 511 to 1,011 ms |
| The same with 8 brokers, until all 40 events have arrived. One round on simulated Kafka. | 5,992 ms | 2,496 ms |
| CPU time of a sidecar with one quiet subscription, at the start and the end of 40 seconds. Real Kafka, one broker. | 0.06 and 0.19 s | 0.08 and 0.28 s |

Kafka itself waits 3 seconds before it starts a group that was empty, which is included in the first row.

**What it costs.** A quiet subscription asks each broker twice per second instead of once every five seconds. That is the last row of the table. Twelve partitions on one broker share one request. We did not measure the load on a large cluster with many quiet pods.

**Safety checks.** `TestQuietHandover` fails with the old value and runs with every code change. The whole simulated suite passes, and the pauses after a silent or a new broker stayed the same. We did not repeat the throughput tests, because the setting only matters when a broker has nothing new.
