# Stop in every case

1 January 2027 · [Guide](../../sdk/README.md#when-a-handler-fails) · [What the sidecar does](../operations/RECOVERY.md#failure-handling) · [Code](../../engine/recovery.go)

**Decision.** An event that is not finished in time counts as a failed attempt, and so does one that cannot be confirmed in quarantine. The count continues when the application reconnects. After three attempts the subscription stops and says why.

## The problem

A subscription stops after three failed attempts. The [fresh look](fresh-look.md#what-did-not-hold-up) found cases where the count started again each time, so that the same event came back without end and nobody heard about it.

| What happened | Before | Now |
| --- | --- | --- |
| A handler always needs longer than the limit | The same event again and again, always as attempt 1 | Attempts 1, 2 and 3, then `the event at partition 0 offset 0 was not finished within 10 seconds, 3 times` |
| A handler never returns | The application waits for it forever. The log has one line, `poll processing expired`. | 30 seconds later the log says `subscription_missing`, and the signal for a blocked subscription is set |
| A rejected event is too large for quarantine, or Kafka refuses it there | The same event again and again | Stops at once with the reason |
| The quarantine topic does not exist | The same, from the first rejected event on | Stops when the subscription starts |
| Kafka does not confirm the quarantine record | The same event again and again | Three attempts, then a stop |
| An event is over 1 MiB | `invalid poll` | `the event at partition 0 offset 0 is larger than the limit of 1 MiB` |
| Kafka cannot be reached when a subscription starts | Nothing in the log | `kafka_unreachable`, once a minute |

## Which event counts

The limit applies to everything that the sidecar delivered together, up to 500 events. When it runs out, only the event that the application has held the longest counts as failed. The others may not have started.

A subscription that is slow but gets further must not stop. Each new round begins with the event that did not finish, so it then has the whole time for itself. It fails three times only if that is not enough either.

## Results

| Case | Result |
| --- | --- |
| A handler that needs 25 seconds with a limit of 10. Real Kafka, this SDK. | Started after 4.3, 17.4 and 30.5 seconds as attempts 1, 2 and 3. `HandlerFailed` named the event after 40.6 seconds, and the blocked signal was set. |
| The same with the published SDK of alpha.2 | Started after 4.6, 17.7 and 30.8 seconds. It ended with a `StatusException` and the same message after 40.8 seconds. |
| A handler that never returns. Real Kafka, this SDK. | `subscription_missing` in the log, and the blocked signal was set |
| A port where no Kafka answers | `kafka_unreachable` with the reason `CONNECTION` after 10 seconds |
| One event of 40 never finishes. Simulated Kafka, order per key, limit of one second. | The others in the same delivery finished as attempt 1. The one came three times, and then the subscription stopped. After the repair it started again as attempt 1. |
| Ten events that need 3 seconds together, with a limit of one second. Simulated Kafka. | All finished in three or four rounds, without a stop |

## Safety checks

- `TestUnfinishedEvent`, `TestSlowProgress`, `TestMissingApplication`, `TestQuarantineImpossible` and `TestTooLargeEvent` cover the cases on simulated Kafka. They run with every code change.
- `TestFailedQuarantine` covers the missing confirmation, and `TestUnreachableKafkaIsLogged` the log line without an address in it.
- The SDK's `eventThatTakesTooLongIsNamed` covers single events and batches.
- We broke nine of the new rules on purpose, one at a time, and the tests noticed each one. A tenth change, an extra size check, made no difference, so we removed it.

## Limits

- The count is kept in the memory of one pod. After a restart, or when Kafka moves the partition to another pod, the event has three new attempts.
- The sidecar cannot end a handler. It can only report one that never returns, and the SDK cannot interrupt code that blocks.
- There is still one limit for everything delivered together. A limit per event is on the [roadmap](../project/ROADMAP.md).
