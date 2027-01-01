# Fourth release review

2 January 2027 · [Third review](release-review-3.md) · [How to release](../operations/RELEASING.md)

What `0.1.0-alpha.4` would ship, compared with `0.1.0-alpha.3`.

**Result.** Nothing found here blocks an alpha for evaluation.

## Vulnerabilities

GitHub scanned the Go code, and the SDK's libraries and build plugins, on 2 January with the [usual tools](vulnerability-scans.md). There are no new findings. The two that the [first review](release-review.md#vulnerabilities) accepted are still listed, for the same reasons. The image was not scanned again. It contains the same libraries as before, and the weekly scan reads it after the release.

## Libraries and licenses

No library was added, removed or updated in the sidecar or the SDK. The sidecar reads its configuration with another part of Go's own library, which refuses a name that is there twice. The image and the SDK now also contain the [NOTICE](../../NOTICE) file.

## Compatibility

The protocol did not change. Both mixed combinations ran with the [test application](../../bench/pilot/README.md) on real Kafka:

| Sidecar | SDK | Result |
| --- | --- | --- |
| `0.1.0-alpha.3`, as published | New | 20,000 events arrived once. |
| New | `0.1.0-alpha.3`, as published | 20,000 events arrived once. |

In both, an event that always failed stopped the subscription after three attempts. After the repair, everything arrived.

## Speed

The repairs did not make it slower. The test application published 60,000 events as fast as it could and processed them at the same time, three times with each sidecar in turns. It did 8,287 to 8,528 events per second with the old one, and 8,478 to 8,924 with the new one.

## Behavior that changed

- A failure that is reported shortly before the time limit [counts](unfinished-events.md#what-alpha-3-still-missed). A subscription that went on without end because of it now stops after three attempts.
- The first event waits until the topics are checked. If the quarantine topic does not exist, no handler starts.
- The sidecar does not start with a setting that is there twice.
- The preview for a replay refuses incomplete records.

## Known gaps

- It has not run with Confluent Cloud, in production or on a Mac.
- The image is not signed.
- The API can still change.
- While Kafka cannot be reached, only the log says so. An alert from Prometheus is on the [roadmap](../project/ROADMAP.md).
