# A second opinion on alpha 3

2 January 2027 · Version 0.1.0-alpha.3 · [Roadmap](../project/ROADMAP.md)

A second reviewer read the code, the guides and the results, and proposed repairs. The reviewer had no Kafka, Docker or Java at hand and said so. We therefore tried out every finding before we changed anything.

**Result.** Six of the seven main findings were right and are repaired. The seventh was partly covered already, and the rest of it is on the [roadmap](../project/ROADMAP.md). Version 0.1.0-alpha.4 is the first with the repairs. None of these problems lost an event.

## The main findings

| Finding | What our trial showed | Now |
| --- | --- | --- |
| The [test application](../../bench/pilot/README.md#read-a-real-topic) could write to a real topic, although it should only read | True for the ordinary Kafka client in it, if its account may write. Its files also contained the IDs of events. | In this mode the application has nothing that can publish. The files have fingerprints instead of IDs. |
| Its report could say `RESULT OK` for an incomplete test | True, for example when one of the two readers had read nothing, or when events arrived without their contents | Each run stores what it promised, and [everything has to fit](../../bench/pilot/README.md#use-it). We broke 35 rules of the report on purpose, and its tests noticed each one. |
| A failure shortly before the time limit was forgotten | True. On real Kafka the attempts were 1, 2, 2 and 2, without a stop. | [Every failure counts](unfinished-events.md#what-alpha-3-still-missed) as soon as it is reported |
| A setting that is in the configuration twice won without a word | True. A second `Ordering` changed the order of a subscription. | The sidecar does not start, and names the setting and the line |
| Handlers got events before the quarantine topic was checked | True. 300 of 300 waiting events were handled before the subscription stopped. | The first event waits for the check, which costs no time that we could measure |
| The [preview for a replay](../operations/RECOVERY.md#authorized-replay-of-a-single-original-position) accepted incomplete records | True. A record without an offset counted as offset 0. | It accepts only complete records |
| A subscription that cannot reach Kafka looks healthy | Partly. Alpha 3 writes `kafka_unreachable`, and the [log alerts](alerts.md) notice it. The Prometheus alerts do not. | Open |

## Smaller points

| Finding | What became of it |
| --- | --- |
| The [orders example](../../examples/orders/README.md) waited for orders that Kafka had not confirmed, possibly forever | It stops and says why. We tried it without Kafka, without the topic and with a wrong order. |
| The automatic check of the example could pass with too few orders | It compares the published orders with the handled ones. It refused seven wrong results that we gave it. |
| The SDK asked for events without looking at the limits of the sidecar | It now stays within them. No sidecar so far had limits that were too low for it. |
| A publisher with nothing to send holds one of 32 places | Described in the [SDK guide](../../sdk/README.md#publish-events) |
| The README took its processor use from another test than its delay | Both now come from evenly spread events, and [one table](even-traffic.md#processor-use) has the processor use of all four kinds of traffic |
| Some sentences in the guides were older than the code | Corrected in the guides of the [engine](../../engine/README.md#delivery-policy), the [SDK](../../sdk/README.md#when-a-handler-fails) and the [metrics](../../deployment/observability/README.md#interpret-the-data) |

## What did not hold up

- **Line breaks at the end of a schema file.** The test application removes them, and the reviewer wanted to keep them. Confluent's own schema library removes them too, so the registry returns the text without them.
- **The error for a quarantine topic.** It does name the cause. The SDK guide shows `…` in its place.

## Why the proposed code was not used as it was

It had not been run with Kafka, and our trials found faults in it. With a schema file that ends in a line break the test application did not start, and in 1 of 12 timings the error still named a healthy event. So we wrote the repairs again in small steps, each with its own tests. Much of the reviewer's design is in them, such as the mode that can only read and the check before the first event.

## Limits

- All trials ran on one machine with one local broker, or on simulated Kafka. Confluent Cloud is still [to be tested](../operations/WORK-TESTS.md).
- The reviewer also proposed larger work, such as tools for schemas and for tests without Kafka. Most of it was on the [roadmap](../project/ROADMAP.md) already.
