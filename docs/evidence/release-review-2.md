# Second release review

1 January 2027 · [First review](release-review.md) · [How to release](../operations/RELEASING.md)

What `0.1.0-alpha.2` would ship, compared with `0.1.0-alpha.1`.

**Result.** Nothing found here blocks an alpha for evaluation.

## Vulnerabilities

Scanned on 1 January with the [usual tools](vulnerability-scans.md): the Go code, the SDK's libraries and build plugins, and a locally built image. There are no new findings. The two that the [first review](release-review.md#vulnerabilities) accepted are still listed, for the same reasons. Neither can be used against what is shipped.

## Libraries and licenses

No library was added, removed or updated in the sidecar or the SDK, so the first review of the licenses still applies. The SDK's build now also locks every version and checksum.

## Compatibility

The protocol between the SDK and the sidecar only gained fields. Both mixed combinations ran with the published `0.1.0-alpha.1` and the [test application](../../bench/pilot/README.md):

| Sidecar | SDK | Order | Result |
| --- | --- | --- | --- |
| `0.1.0-alpha.1` | New | Strict | 5,000 events arrived once and in order per key. |
| New | `0.1.0-alpha.1` | None | 5,000 events arrived once. |

In both, a failing handler ended the subscription at the first exception, and everything arrived after the repair. That is what the [upgrade notes](../operations/OPERATIONS.md#replay-upgrades-and-rollback) promise.

Applications should be built again, because some SDK functions have new parameters. The second row ran an application built with the new SDK, not one built with the old.

## Behavior that changed

- An event that fails three times stops the subscription. `OnFailure` can be set to `wait` instead.
- Any exception in a handler counts as a failed attempt.
- The sidecar gives up on a silent broker after 8 seconds instead of 20.

## Known gaps

- It has not run with Confluent Cloud, in production or on a Mac.
- The image is for Linux on x86-64 only, and it is not signed.
- The API can still change.
- On a quiet topic, the first event after a restart can arrive a few seconds late. This has not been measured properly.
