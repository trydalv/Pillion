# Delivery recovery and controlled replay

## Operating policy

The current consumer processes one bounded poll per subscription. Configure policies on each subscription in the same JSON as the group and topic. All topic names below are examples. Access, retention, provisioning and authorization stay with the platform.

```json
{
  "Topic": "orders",
  "Group": "example.analytics",
  "Ordering": "none",
  "MissingOffset": "stop",
  "WarnAgeSeconds": 3600,
  "OnFailure": "stop",
  "QuarantineTopic": "orders.analytics.quarantine"
}
```

- `MissingOffset` defaults to `stop` in cloud mode and `earliest` in local mode. A genuinely new group or partition needs an approved starting point. To bootstrap from retained history, explicitly allow `earliest`, process and verify each partition's committed position, then roll back to `stop`. An empty partition may still lack a checkpoint. See [adding partitions](OPERATIONS.md#adding-partitions). An out-of-range fetch fails even when earliest bootstrap is enabled.
- `WarnAgeSeconds` checks the timestamp of fetched records and emits `retention_risk` at most once per minute per subscription and process. Zero disables the check. The template's hour is an example. Subtract detection, remediation and catch-up time from effective retention when choosing the threshold. Also monitor broker log start, committed position, consumer lag and last progress externally. A stopped consumer cannot report the age of unfetched records. Size-based retention and incorrect producer clocks can invalidate age estimates.
- `OnFailure` decides what happens after the third failed attempt, or after a rejection that does not go to quarantine. With `stop`, the default, the application gets the error and the subscription ends. With `wait` the subscription pauses for 30 seconds, tries the event again and repeats this until it succeeds. Use `wait` only where waiting can help, such as when a database is down. One bad event then holds up every partition of that pod. The pod also leaves the consumer group for each pause, so Kafka moves its partitions to other pods, where the same event fails again. Events that finished behind it are delivered again in each round.
- Leave `QuarantineTopic` absent unless the service owner has explicitly agreed to skipping a permanently rejected event. It is valid only for `none`. With `key` or `partition`, later events would overtake the one that was moved. Configure a separate pre-existing, access-restricted topic per subscription, with sufficient replication, minimum in-sync replicas, retention and message-size headroom for a JSON envelope carrying Base64 fields. A source broker topic must never double as a quarantine target.

### Failure handling

| Observed condition | Engine behavior | Operator action |
| --- | --- | --- |
| Retry history full | A new failed position beyond 1,000 remembered positions stops the subscription with `RESOURCE_EXHAUSTED`. Updating an existing count still works. | Inspect ownership changes, saved offsets and unresolved effects before restarting the sidecar. Restart clears local history and can repeat work. |
| Concurrent failures | A final handler failure on a live stream still triggers stop or wait when another partition's quarantine or commit is uncertain. | Inspect both signals. Reconcile the uncertain operation separately before replay. A changed topic ID resets both attempts and the ten-second rejection history. |
| Failed attempt | Log `handler_failed`. Retry with a new token up to three total attempts. Jittered waits are 50–99 ms and 100–199 ms. | Fix the dependency. The count continues when the application reconnects. It starts again once the event has stopped the subscription, when the sidecar restarts and when another pod takes over. |
| Event not finished within `PageSeconds` | End the stream with DEADLINE_EXCEEDED. The event that the application has held the longest counts as one failed attempt, logged as `handler_failed` with the reason `TIMEOUT`. The next stream continues the count. After the third time the subscription stops or waits. An event that finishes at the second or third try does not stop anything, so a slow subscription that gets further keeps running. | Make the handler faster, lower `PollRecords` or raise `PageSeconds` up to 15. |
| Quarantine not possible | Kafka refuses the record because of its size, the topic or the permissions: log `quarantine_refused` and stop or wait at once. No confirmation: log `quarantine_uncertain` and try again on the next stream, three times in total. A missing quarantine topic is already found when the subscription starts, before the first event. | Correct the topic, its `max.message.bytes` or the permissions. The sidecar sends at most 1 MiB, and the envelope makes an event about a third larger. |
| Application does not come back after an interruption | Log `subscription_missing` after 30 seconds and set `sidecar_subscription_blocked`. | Look for a handler that never returns. The SDK waits for running handlers before it reconnects. |
| Kafka cannot be reached when a subscription starts | Log `kafka_unreachable` once a minute with the kind of problem, and keep trying. | Check the address, the network and the TLS settings. |
| Rejection or exhausted retries under partition ordering | The failed head stays unresolved. Other partitions from the current poll can finish. The subscription then stops, or waits if `OnFailure` says so. | Repair the event or handler and reopen. A hot partition can still stall the next poll. |
| Rejection or exhausted retries under key ordering | Other keys continue while the event is retried. After that it stays unresolved and blocks its key. The sidecar sends nothing more behind it in its partition. Earlier events and other partitions from the current poll can finish. The subscription then stops or waits. | Follow the [blocked event steps](OPERATIONS.md#diagnostics-and-response). Events that had already finished behind the failed one are delivered again. A slow key can still stall the next poll. |
| Exhausted retries under unordered delivery | The event stays unresolved, and nothing more is sent behind it in its partition. The rest of the current poll can finish. The subscription then stops or waits. | Diagnose before resuming. Exhaustion alone never allows quarantine. |
| Explicit unordered rejection with approved quarantine | Resolve only after the shared producer confirms the quarantine record. No destination or no confirmation means no progress past the rejection. | Inspect and deduplicate the quarantine records. On uncertainty reconcile before intervening. |
| Five distinct rejections in ten seconds, with quarantine | Log `handler_outage`. Stop or wait before acting on the triggering result frame, so that a broken handler cannot move a whole topic into quarantine. | Find out why the handler rejects so much. Up to four earlier rejections may already have been quarantined. The count is local to a subscription and pod. |
| Disconnected application or expired poll | Close the consumer, invalidate credits, rejoin from committed progress on reconnect. | Reconcile repeated effects using source and event ID. |
| Lost broker or group coordinator | Log `consumer_lost` with the failed operation and a fixed reason. Keep the consumer and retry for up to 25 seconds. After that, or if the group has moved on, close it and rejoin from committed progress. Log `consumer_resumed` with the pause once a commit succeeds or records flow again. | Redelivery is possible if the consumer closes. Check broker health if losses repeat or no resume follows. A quiet topic also delays the resume message. |
| Missing topic, denied access or refused credentials | Log `subscription_stopped` with the reason and end the subscription. A topic has to be missing for ten seconds. Publishing logs `publish_refused`. | Correct the configuration, the topic or the permissions. The [preflight job](../../deployment/confluent/README.md#preflight-rollout-and-rollback) finds missing topics before a rollout. |
| Missing checkpoint or offset outside retention | Report FAILED_PRECONDITION under the stop policy. | Preserve logs and compare group offsets against broker log start and end. Escalate loss. Never silently jump to the end. |

Use the optional [Loki alert example](../../deployment/observability/recovery.loki.yaml) if your log pipeline exposes matching labels. It is deliberately outside the Argo CD manifests. Adapt routing, labels and windows and test notification delivery before relying on it. Monitor `offset_missing`, `offset_out_of_range`, `record_blocked`, `subscription_stopped`, `subscription_waiting`, `subscription_missing`, `publish_refused`, `kafka_unreachable`, `handler_outage`, `quarantine_uncertain`, `quarantine_refused` and `quarantine_confirmed`. These signals omit payloads and customer keys. A malformed record, one with only half of the sidecar identity or an unrecognized writer fails the poll before handler dispatch. Correct the mapping or upstream defect. These failures never cause automatic quarantine.

## Authorized replay of a single original position

1. Obtain an incident ticket and service-owner approval. Record environment, cluster, topic incarnation, group, subscription, catalog, source partition and offset, reason, target, handler version and operator. Confirm the failing condition is fixed. Use a dedicated operator identity limited to reading the required quarantine data and writing the approved isolated recovery target. Do not give the runtime sidecar replay privileges.
2. Verify the target feeds only the intended handler. A dedicated recovery binding needs its own group and the same approved schema IDs as the original data. Confirm authorization, identity deduplication, ordering implications and access to data before reading it. Never replay to the shared source by default. Do not reset the live group.
3. Export the exact Kafka quarantine **values** for the approved position into a restricted temporary stream, one JSON object per copy. Use the original cluster and approved topic only. The Kafka key encodes subscription, group, original topic, partition and offset, so retries of the same position can be detected. Match the key to the envelope. Keep raw data out of logs, tickets and Git.
4. Preview the values using the local tool below. It reads at most 16 MiB and rejects conflicting copies, incomplete envelopes, missing identity headers, scope mismatches and invalid framing. For records without identity headers the ID must contain a nonzero 32-character lowercase hexadecimal topic ID followed by the canonical partition and offset. Independently check the topic ID against the approved original incarnation, especially after recreation. It performs no network operations. It cannot grant access, establish provenance or verify your approvals.
5. With the approved operator publisher, send **one** copy to the isolated target. Decode the envelope's Base64 `Key`, `Value` and `Headers[].Value` to their exact original Kafka bytes. Preserve nulls, empty bytes, duplicate headers, header order, original event ID, source and existing schema prefix. A null `Value` is a tombstone. Do not publish the JSON envelope as an event and do not frame the Avro value twice. Keep the original timestamp and coordinates in the audit record. Do not use offsets from another cluster.
6. Wait for broker confirmation, then verify exactly one intended business effect or a known duplicate. Stop on an uncertain write. Record the target position, count, outcome and reviewer. Rate-limit to one reviewed position at a time. Dispose of temporary data under the organization's retention policy. Keep the quarantine evidence until the approved expiry.

Example from `engine/` using an approved export in a secure directory outside Git. Use a byte-preserving shell redirect for UTF-8 input.

```sh
go run ./cmd/replay-plan -subscription analytics -group example.analytics -topic orders -partition 0 -offset 7 -catalog orders-v1 -target orders.analytics.recovery < /secure/approved-values.jsonl
```

An event from [another application](../evidence/foreign-events.md) gets its ID from its place. In a recovery topic it therefore has a new one, unless you add the headers `sidecar.source` and `sidecar.event-id` with the values from the envelope.

### Duplicate effects and unknown publications

A crash between durable quarantine and source commit can create two quarantine copies. A crash after the handler's effect but before the source commit can redeliver an already applied event. Use an atomic inbox entry keyed by `(source, event ID)` in the same transaction as the business change, or the receiving system's idempotency mechanism. Deduplicating quarantine copies by position addresses a different problem from deduplicating business events.

Keep each publication's stable identity and individual receipt. Reconcile UNKNOWN and missing receipts against the originating outbox, a permitted readback or the downstream effect ledger. Retry only under an explicit duplicate-safe policy and preserve the ID. Never replay an entire mixed batch because a connection failed.

## Local fault tests

For a simulator run without Docker, run `go run .` from `engine/simulator/` with Go 1.27 or later. This changes simulated leadership and kills real test processes. Set `M6_SECONDS` to change the four-second publication window. The [local evidence](../evidence/M6-local.md) separates these results from real broker qualification.

Run `.\engine\recovery.ps1` from the repository root with Docker Desktop using Linux containers. The script starts three disposable Kafka brokers and uses synthetic data with replication factor three and minimum ISR two. It kills the initial partition leader, checks replacement leadership, restarts the original broker, then executes the application and sidecar crash tests. No host ports, Docker socket mount or cloud credentials are required. The script cleans up only its own Compose project. Results remain under `engine/build/m6-*/`. The default publication window is 30 seconds. `-Seconds` accepts 20–150 seconds. This is a short fault exercise. Run a separate long soak and staging qualification before pilot approval.
