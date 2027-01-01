# Third release review

1 January 2027 · [Second review](release-review-2.md) · [How to release](../operations/RELEASING.md)

What `0.1.0-alpha.3` would ship, compared with `0.1.0-alpha.2`.

**Result.** Nothing found here blocks an alpha for evaluation.

## Vulnerabilities

Scanned on 1 January with the [usual tools](vulnerability-scans.md): the Go code, and the SDK's libraries and build plugins. There are no new findings. The two that the [first review](release-review.md#vulnerabilities) accepted are still listed, for the same reasons. The image was not scanned again. It contains the same libraries as before, and the weekly scan reads it after the release.

## Libraries and licenses

No library was added, removed or updated in the sidecar or the SDK. The builds for x86-64 and ARM use the same modules, which a check now compares.

## Compatibility

The protocol did not change. Both mixed combinations published and handled an event on real Kafka, with an application that was built with the published SDK of alpha.2:

| Sidecar | SDK | Result |
| --- | --- | --- |
| `0.1.0-alpha.2`, rebuilt and identical to the published one | New | Worked, without building the application again |
| New | `0.1.0-alpha.2`, as published | Worked. An event that never finishes [stops the subscription](unfinished-events.md#results) as well, with a less specific exception. |

This was one event in each direction, not a long run.

## Behavior that changed

- An event that is not finished in time three times [stops the subscription](unfinished-events.md). Before, it came again without end.
- A subscription whose quarantine topic does not exist stops when it starts.
- The sidecar asks Kafka for new events [every 500 ms](quiet-topics.md) on a quiet topic, not every 5 seconds.

## Known gaps

- It has not run with Confluent Cloud, in production or on a Mac. The ARM image runs [the example](../../examples/orders/README.md) on a Linux machine with every code change.
- Publishing one image for two processors was tried only with a local registry. This release is the first real run.
- The image is not signed.
- The API can still change.
