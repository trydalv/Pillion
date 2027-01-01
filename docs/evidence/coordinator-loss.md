# Keeping the consumer through a broker failure

30 December 2026 · [Reproduction](../../bench/perf/README.md#load-test-at-the-deployment-limits) · [Results](data/coordinator-loss.csv)

**Decision.** Keep the Kafka consumer and retry the commit for up to 25 seconds when a broker fails. Update franz-go from 1.18.1 to 1.22.5, which forgets a dead group coordinator. Together they cut the median pause from 24.4 to 13.9 seconds when the coordinator fails.

## Cause

The sidecar closed its consumer after the first failed commit. A replacement then waited for the old member's 12 second session to expire. The new coordinator would still have accepted the old member, so that wait was avoidable.

Keeping the consumer was not enough. franz-go 1.18.1 caches the group's coordinator and never forgets a dead one. The replacement broker was ready after about 7 seconds, but heartbeats and commits kept going to the old address. Version 1.21.0 fixed this.

| Version | Pause after losing the coordinator, three runs |
| --- | --- |
| Before | 21.1, 24.4 and 25.4 s |
| Consumer kept, franz-go 1.18.1 | 14.9, 23.1 and 23.5 s |
| franz-go 1.22.5 alone | 19.6, 20.4 and 24.5 s |
| Both | 9.8, 13.9 and 14.8 s |

## Results with both changes

A later change [shortened these pauses](leader-change.md).

Same setup as the [pod limit tests](pod-limits.md), three runs per case, 512 MiB and 1 CPU.

| Case | Result |
| --- | --- |
| Coordinator killed for about 15 seconds | Median pause 13.9 s, before 24.4 s |
| Another broker killed for about 15 seconds | Median pause 7.7 s, before 12.7 s |
| Typical, large and extreme compression | Peak 103, 166 and 245 MiB, before 115, 169 and 239 MiB |
| Quiet topic, 5 events per second | 99% within 32 ms |
| Publishing | Peak 53 MiB, 99% of receipts within 28 ms |
| Broker killed while publishing | Receipts stalled for 7.7 to 8.3 s |
| Same, publishing and consuming | Receipts stalled for 7.7 to 12.4 s |

All 30 runs passed with nothing missing or delivered twice. The application did not have to reconnect in any consuming run.

## Safety

- **Same group member.** The page blocks a rebalance while its commit is retried. If the group has moved on, the broker refuses the old generation. The consumer then closes and unfinished work is delivered again, as before.
- **Only outages are retried.** Connection errors, timeouts and coordinator changes qualify. Failed authentication, missing permissions and an outdated generation close the consumer at once.
- **Bounded.** The page deadline is at most 15 seconds and an outage adds at most 25. Both stay under the 45 second rebalance timeout. After that the stream ends with `UNAVAILABLE`.
- **Shutdown is unchanged.** A drain during an outage ends with an error rather than claiming that work is saved.

`TestCommitOutage` covers a short outage, a lost membership, a drain and an outage beyond the limit against a real broker.

**Trade-off.** Handlers can finish the rest of a page, up to 500 events, while Kafka is unreachable. If the commit never succeeds, those events are delivered again.

## A setting that changed meaning

`MaxConcurrentFetches(0)` meant one fetch per broker in franz-go 1.18.1. Since 1.21.0 it means no fetching between polls. On a quiet topic that raised the 99th percentile from under 0.1 to about 3 seconds. The engine now uses `-1`. `TestIdleLeaders`, which runs in the hosted checks, fails with the old value.

## Dependency review

| Module | From | To |
| --- | --- | --- |
| `github.com/twmb/franz-go` | 1.18.1 | 1.22.5 |
| `github.com/twmb/franz-go/pkg/kmsg` | 1.9.0 | 1.15.3 |
| `github.com/klauspost/compress`, indirect | 1.20.2 | 1.20.5 |
| `github.com/pierrec/lz4/v4`, indirect | 4.1.22 | 4.1.34 |

- **Scope.** Same upstream and purpose, and no new modules. The [release notes](https://github.com/twmb/franz-go/blob/master/CHANGELOG.md) from 1.19 to 1.22.5 were searched for changes to the options the engine uses. The fetch setting was the only one that needed a change.
- **Maturity.** 1.22.5 was published on 23 December 2026, a week before this test. The coordinator fix dates from 1.21.0.
- **Rollback.** Restore the previous image. No stored data or configuration changes.

## Limits of the test

One host ran the brokers, sidecar and worker. Most of the remaining pause is Kafka detecting the failure and moving the coordinator. Confluent Cloud can behave differently.
