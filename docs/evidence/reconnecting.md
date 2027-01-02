# Reconnecting to the sidecar

2 January 2027 · After 0.1.0-alpha.5 · [Why](sidecar-upgrades.md#reconnecting-takes-too-long) · [Raw times](data/reconnecting.csv)

**Result.** When the sidecar comes back, the SDK now publishes again within 0.7 seconds and has its subscriptions open within 5 seconds, no matter how long the sidecar was away. Before, both could take more than half a minute. We also repaired a fault that ended a subscription for good when the sidecar was killed. Applications need no change.

## What was wrong

- **Long pauses.** After each failed attempt, gRPC waits longer before it connects again, up to about two minutes. Every call fails meanwhile. Now the SDK ends this pause every second while the sidecar is away. That costs one local connection attempt per second.
- **A subscription that did not come back.** If the SDK opened a subscription again just while the old connection closed, gRPC reported `UNKNOWN: channel closed`. The SDK took that for a final error, and `subscribe` threw it. Now it tries again. An `UNKNOWN` that the sidecar itself sends still ends the subscription.

## How long it takes

We killed the sidecar and started it again later. Each run had 20 clients with their own connections, which published every 0.2 seconds. Eight of them also had a subscription. The times start when the new sidecar accepts connections. They are the range of two runs for each length, or of one run where marked.

| Without a sidecar for | Publishing, alpha.5 | Publishing, now | Subscription, alpha.5 | Subscription, now |
| --- | ---: | ---: | ---: | ---: |
| 10 s | 0.1–7.8 s | 0.1–0.5 s | 0.4–11.0 s | 0.2–4.6 s |
| 20 s | 4.2–9.1 s * | 0.1–0.6 s | 6.2–12.0 s * | 0.1–4.5 s |
| 45 s | 0.5–29.6 s * | 0.1–0.6 s | 1.3–28.0 s * | 0.5–4.9 s |
| 90 s | 13.8–35.5 s * | 0.3–0.7 s | 18.7–37.2 s * | 0.4–3.9 s |

\* One run. The other one broke off because a subscription had ended for good, as described above.

What remains for a subscription is the SDK's own pause of up to five seconds between two attempts.

## Killed again and again

In two runs each, we killed the sidecar 27 times in total and started it again 0.3 seconds later. Eight clients each had a subscription and published every 20 ms.

| SDK | Interrupted subscriptions | Ended for good |
| --- | ---: | ---: |
| alpha.5 | 216 | 10 |
| Now | 216 | 0 |

An application with `runWorker` would have ended and been started again. One that calls `subscribe` directly would have received nothing until somebody noticed.

## Checks that stay

[`MessagingTest`](../../sdk/kotlin/src/test/kotlin/pillion/MessagingTest.kt) runs with every code change.

- `reconnectsSoonAfterALongInterruption` stops a server for 11 seconds, which ends in the middle of a pause of gRPC. Two seconds later the first `publish` has to work, and the subscription has to be open within 6.5 seconds. It fails with the SDK of alpha.5. While the server is away, `publish` still fails at once.
- `closingConnectionIsNotAFinalError` checks which errors are final. `terminalFailuresAreVisibleAndNeverRetried` checks that an `UNKNOWN` from the sidecar still is. The race itself is too rare for a regular test.

All 33 tests of the SDK passed with `gradle -p sdk/kotlin test`.

## Limits

- Everything ran on one machine with 4 CPUs and simulated Kafka, without Kubernetes. "alpha.5" is the source from before this change, which has the same connection code.
- The first of the two timing runs had only the repair of the pauses. The second had both.
- An open subscription does not have its partitions yet. After a kill, Kafka first [waits for the old session](sidecar-upgrades.md#results) to end, about 12 seconds.
- A `publish` while the sidecar is away fails as before. The SDK does not repeat it.
- The programs for these trials are not in the repository.
