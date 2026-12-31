# One rule for failing handlers

31 December 2026 · [Guide](../../sdk/README.md#when-a-handler-fails) · [Setting](../operations/RECOVERY.md#operating-policy) · [Code](../../engine/recovery.go)

**Decision.** Every exception from a handler counts as a failed attempt. After three attempts the subscription stops, and the application gets its own exception together with the event and its position in Kafka. A setting makes the subscription wait and try again instead. Every attempt is logged.

## The problem

The outcome depended on how a handler failed.

| What happened | Before | Now |
| --- | --- | --- |
| The handler threw `RetryEvent` | Three attempts, then a general error that did not name the event | Three attempts, then an error with the event, its position and the cause |
| It threw any other exception | The subscription stopped at the first failure | Same as above |
| Five events failed within ten seconds, as in an outage | The sidecar paused for 30 seconds and the SDK reconnected, again and again. The application saw no error. | Same as above |

The last case was the worst one. The more that went wrong, the less the application heard about it.

## The change

- **Three attempts for every exception**, with short pauses in between. An `Error` such as `OutOfMemoryError` and an event that cannot be read still stop the subscription at once.
- **Finish, save, stop.** After the third failure, the sidecar lets the running events finish and saves as much as it can. Then it ends the subscription. The failed event is never skipped.
- **Say what failed.** `subscribe` throws `HandlerFailed` with the event ID, the partition, the offset and the original exception as its cause.
- **Show each attempt.** The sidecar logs the partition, the offset, the attempt and the type of the exception, but not its message, which can contain customer data. Handlers can read `event.attempt`. The metric `sidecar_subscription_blocked` and an alert show a subscription that is stuck.
- **Wait if you prefer.** With `OnFailure` set to `wait`, the subscription pauses for 30 seconds after three failures and tries again until it works.

## Results

| Case | Result |
| --- | --- |
| Every handler fails, as in an outage | Stopped after 0.2 to 0.4 seconds in 24 runs, eight for each order. Nothing was saved, and all 40 events came again after the repair. |
| One event of 40 fails | The others finished. The saved position in its partition was exactly the failed event. |
| One event fails while another handler is stuck | Stopped with the failure at the end of the time limit, instead of reconnecting |
| The application stops while an event fails for the last time | A normal stop, and the event comes again |
| `wait`, with the cause repaired later | Paused, tried again and went on. The metric cleared. |
| Packaged SDK on real Kafka | Three attempts, then the error named the event and its position and held the exception of the last attempt. After the repair the event was processed. |

The first five cases use simulated Kafka, and each passed eight times in a row.

| Speed while nothing fails | Before | Now |
| --- | --- | --- |
| Reading events without any work | 128,700 per second | 127,600 per second |
| CPU for each of these events | 15.4 µs | 15.3 µs |
| Typical delay at 5,000 events per second | 6.0 ms | 6.1 ms |
| The slowest 1% take at least | 11.0 ms | 10.3 ms |
| CPU at that rate | 0.33 cores | 0.35 cores |

The differences are smaller than the variation between single runs. Each value is the middle one of six runs, or of three with steady traffic, on one machine with one local broker. CPU counts the application and the sidecar together. Without work, single runs varied between 111,000 and 153,000 events per second.

Raw data without work: before [CSV](data/worker-da6401b15f.csv), [CSV](data/worker-d48cbf9dd0.csv), now [CSV](data/worker-3c81411820.csv), [CSV](data/worker-152db991bd.csv). With steady traffic: before [CSV](data/worker-f7b5757a89.csv), now [CSV](data/worker-94d315c579.csv).

## Safety checks

- `TestOutageStops`, `TestOneFailureCommitsTheRest`, `TestSlowHandlerDuringFailure`, `TestStopDuringFailure` and `TestFailureWaits` cover the table above.
- `TestEveryAttemptIsLogged` and `TestAttemptLogLimit` check the log lines. After 30 lines in ten seconds, one more says that the rest is left out.
- `TestNoMassQuarantine` and `TestRetriesAreNoOutage` check the limit for quarantine. After five rejected events within ten seconds, the sidecar stops instead of moving everything there. Failed attempts do not count towards it.
- The SDK's own tests cover the cause of the error, timeouts, batches, cancellation and an older sidecar.
- We broke sixteen of the new rules on purpose, one at a time. The tests noticed thirteen. The other three showed gaps in the tests, which we closed: the wrong exception as the cause, failed attempts that counted as rejections, and an alert that cleared before the subscription had worked for a minute.
- The engine, recovery and SDK suites passed on real Kafka. They kill brokers, sidecars and applications, and all 13,400 events of the recovery test were accounted for.

## Limits

- The number of attempts and the pauses are fixed.
- Attempts are not stored. After a restart, the event gets three new ones. A pod that restarts by itself therefore keeps trying, with the growing pauses of Kubernetes.
- In `subscribeBatch`, an exception counts for every event in the batch. Return a decision per event to avoid that.
- With an older sidecar or an older SDK, the [earlier behavior](../operations/OPERATIONS.md#replay-upgrades-and-rollback) applies.
