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

The limit applies to everything that the sidecar delivered together, up to 500 events. When it runs out, only the event that the application has held the longest counts as failed. The others may not have started. Failures that the application has already reported count too.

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

## What alpha 3 still missed

A second reviewer read the code of 0.1.0-alpha.3 on 1 January 2027 and found two gaps. We found a third one while we repaired them. Version 0.1.0-alpha.4 is the first that closes them.

- **Forgotten failures.** When the time ran out, the sidecar remembered only the event that had taken the longest. It forgot failures that the application had already reported. So an event could come back without end, or the error could name a healthy one. Now the sidecar remembers every failure as soon as the application reports it.
- **Events before the check.** The check for the quarantine topic ran beside the first events, so handlers worked on them although the subscription was about to stop. Now the first event waits until the check is over. That costs no time we could measure, because joining the consumer group takes longer.
- **The wrong reason.** For an event whose value alone is over 1 MiB, the error said that the schema ID was missing. Our test had used exactly 1 MiB, where the message was right.

| Case | 0.1.0-alpha.3 | Now |
| --- | --- | --- |
| A handler that gives up after 9.96 seconds, with a limit of 10. Real Kafka, this SDK. | Attempts 1, 2, 2 and 2 in 56 seconds, without a stop or a signal | Attempts 1, 2 and 3. `HandlerFailed` came after 40.7 seconds, and the blocked signal was set. |
| One event always fails. The 20 behind it take 400 ms each, two at a time, with a limit of one second. Simulated Kafka, 12 different times until the failure. | The error named a healthy event in 6 of the 12 | It named the right event in all 12 |
| 300 events wait, and the quarantine topic does not exist. Simulated Kafka. | Handlers finished all 300 before the subscription stopped | No handler got an event |

## Safety checks

- `TestUnfinishedEvent`, `TestSlowProgress`, `TestMissingApplication`, `TestQuarantineImpossible` and `TestTooLargeEvent` cover the cases on simulated Kafka. They run with every code change.
- `TestFailedQuarantine` covers the missing confirmation, and `TestUnreachableKafkaIsLogged` the log line without an address in it.
- The SDK's `eventThatTakesTooLongIsNamed` covers single events and batches.
- `TestEveryFailureCounts` covers the two cases that alpha 3 missed, and `TestSuccessForgetsFailures` that the count ends with a success. We broke six rules around them on purpose. The tests noticed five at first, and the second of these tests closes the gap that the sixth showed.
- `TestQuarantineImpossible` also checks that no event comes before the check is over, and `TestForeignEvents` that a new topic with an old name starts with attempt 1. `TestSignalStaysWithoutKafka` and `TestLateTopic` check that the blocked signal clears only after a minute of reading the topic. We broke six rules around them on purpose, and the tests noticed each one.
- We broke nine of the new rules on purpose, one at a time, and the tests noticed each one. A tenth change, an extra size check, made no difference, so we removed it.

## Limits

- The count is kept in the memory of one pod. After a restart, or when Kafka moves the partition to another pod, the event has three new attempts.
- The sidecar cannot end a handler. It can only report one that never returns, and the SDK cannot interrupt code that blocks.
- There is still one limit for everything delivered together. A limit per event is on the [roadmap](../project/ROADMAP.md).
