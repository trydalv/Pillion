# Events from other applications

1 January 2027 · [Guide](../../sdk/README.md#read-topics-from-other-applications) · [Test](../../engine/foreign_test.go)

**Decision.** Pillion reads Avro events that other applications wrote. An event without the headers `sidecar.source` and `sidecar.event-id` gets an identity from its place in Kafka.

| Field | Value |
| --- | --- |
| `source` | `kafka` |
| `id` | The topic's ID, the partition and the offset, such as `5f0c3c1e8d3b4a55b0a4a3a6f1d2e3c4/3/41` |

## Why this form

- **It stays the same.** An event that is delivered again, after a restart or to another pod, has the same ID.
- **It contains the topic's ID, not its name.** A topic that is deleted and created again starts from offset 0. With the name, new events would look like old ones, and a handler that skips repeats would lose them. Also, the application does not see the real topic name.
- **It must not change later.** Applications store these IDs. A test pins the format.
- **There is no setting for it.** An event with only one of the two headers is a mistake and still stops the subscription.

## Safety checks

The test runs on simulated Kafka on every code change, and on real Kafka with `engine/test.ps1`. It checks:

- the same ID after a second delivery
- another ID for the same offset after the topic is deleted and created again, and no failed attempts left from the old topic
- key, headers and an event without a value (a tombstone)
- events with and without Pillion's headers in one topic
- a clear error for a schema that is not configured

## Limits

- If the other application sends an event twice, the copies have different IDs. Use a business key from the event where that matters.
- A copy of the topic, such as in another cluster, has other IDs.
- The topic needs an ID. Kafka before 2.8 has none, and the subscription then stops with an explanation.
- Every schema has to be configured before the other application uses it. One that is unknown stops the subscription.
- Only the usual Confluent format works, with the schema ID in front of the value.
- The test uses synthetic events. No real topic has been read yet.
