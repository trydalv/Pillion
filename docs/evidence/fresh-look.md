# A fresh look at the whole project

1 January 2027 · Version 0.1.0-alpha.2 · [Roadmap](../project/ROADMAP.md)

All code, guides and plans were read again, and everything that looked wrong was tried out. This page has what the trials showed on that version. The [roadmap](../project/ROADMAP.md) shows what has been fixed since.

## What did not hold up

| Trial | Result |
| --- | --- |
| A handler that needs 25 seconds, with the default limit of 10. Published sidecar and SDK, real Kafka. | The same event started after 4, 22 and 40 seconds, each time as attempt 1, until the trial ended. Nothing stops the subscription. The log has one line, `poll processing expired`, and the signal for a blocked subscription stays at 0. |
| Reject an event of 800 KiB that should go to quarantine. Simulated Kafka. | The quarantine record becomes larger than the sidecar can send. The event comes back as attempt 1 in all four rounds, and the signal stays at 0. |
| Reject an event when the quarantine topic does not exist. Simulated Kafka. | The same. |
| Run an application on the computer itself, with the published sidecar in Docker and its port opened. | `UNAVAILABLE: Network closed for unknown reason`. The sidecar accepts connections only from inside its own container, and refuses any other address in `Listen`. The same application works when it runs in the sidecar's network. |
| Read an event over 1 MiB from another application. Simulated Kafka. | The subscription stops, which is right. The reason is only `invalid poll`, without the partition and offset. |

The first three go against the [decision](../project/MILESTONES.md#decisions-on-31-december-2026) to stop early. That rule counts failed attempts, and these cases start counting again each time. For the quarantine cases the sidecar at least counts an `uncertain` result, which the example alert `SidecarRecoveryRequired` includes.

## Slow start on quiet topics

The sidecar lets Kafka hold a request for up to 5 seconds when there is nothing new. Kafka's own Java client uses 500 ms. A partition that is added to the consumer has to wait for the request that is already under way. Six rounds each, on one real broker with four partitions:

| | 5 seconds, as today | 500 ms |
| --- | ---: | ---: |
| First event after a restart, when only some partitions have a saved position | 8,019 to 8,040 ms | 3,525 to 3,542 ms |
| First events after another pod has left | 5,005 to 5,012 ms | 511 to 1,011 ms |

Kafka itself waits 3 seconds before it starts a group that was empty. Busy topics do not have this delay, because Kafka answers as soon as there is an event. The shorter time means more requests while nothing happens.

## What held up

- **A topic that is deleted while it is read.** The subscription stopped with `Kafka has no topic` about 20 seconds later. On simulated Kafka it stayed silent, so the simulator is wrong here.
- **Kafka 4.2.** 15 delivery tests passed on a real Kafka 4.2.0. They cover order during handover, failing handlers, shutdown and many publishers. The regular checks use Kafka 3.8.
- **Java 17.** The SDK builds for it without a change to the code, and its 24 tests pass. They ran on Java 21, so a real Java 17 is still to be tried.
- **ARM processors.** The sidecar compiles for ARM. It has not run there.

## Limits

These were short trials on one machine with 4 CPU cores. They show that something happens, not how often. The trial of the shorter wait did not measure throughput or the extra requests.
