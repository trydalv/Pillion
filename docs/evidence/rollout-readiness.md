# Consumer rollout readiness

2 January 2027 · [Hardening plan](../project/HARDENING.md) · [Baseline](hardening-baseline.md#readiness-without-kafka) · [Probe selection](../operations/OPERATIONS.md#what-readiness-proves)

Local Windows amd64 checks on `astra/hardening` over `51a6d52`, with Go 1.27.5 and kubectl 1.36.1. These changes are in source. The Kubernetes and Confluent Cloud outcomes are still open.

## What changed

The process can start on `-action=probe` and the application can open streams before Kafka answers. The alpha.6 `-action=ready` still reports open streams. The new `-action=rollout` asks the existing loopback health service about `subscriptions-joined`. It requires at least one subscription. For every configured name the current stream must have passed topic discovery, including any quarantine topic, and received a group assignment callback. An empty assignment qualifies.

The [stream owner](../../engine/subscribe.go) records the two signals in either order. The callback touches only a flag belonging to that stream. Only the owner changes [health state](../../engine/readiness.go), so a late callback from an older consumer cannot qualify a replacement. Drain and close clear the new approval. The probe adds no network calls to Kafka, delivery acknowledgements or offset changes.

## Local observations

| Case | Result |
| --- | --- |
| [Broker accepted a request and withheld replies](../../engine/readiness_test.go) | All eight samples over 35 seconds passed process and stream checks. All eight failed rollout. The engine logged `kafka_unreachable` after 11 seconds. |
| No subscriptions, streams without credit, one stream reopened or health shut down | Rollout stayed closed until all current streams qualified. No subscriptions never qualifies. |
| [Two consumers on one quiet partition](../../engine/access_test.go) | Both passed after joining the same group. At least one owned no partition. Neither needed an event. Draining each revoked its approval. |
| Shared interruption | After the first worker joined, the test closed its broker connections and refused new dials for both workers. Independent metadata checks failed for each. The established stream retained its approval and the new one stayed blocked. After restoring connectivity both passed without reopening the application streams. |
| Topic created late | Rollout failed while the topic was missing and passed after the topic appeared and the worker handled the first event. |
| Denied access | The simulator rejected restricted reads, a denied group and a bad password. The failed subscriptions did not retain rollout approval. This test checks the state after failure. |

A join proves contact during this stream. It can precede offset validation and the first fetch. An established stream can keep its approval during an outage. Check receipts, error rates and group positions independently. A publisher needs separate evidence of a successful write. Use this signal only for worker readiness. Neither restart the sidecar on this signal nor trigger automatic rollback from it alone.

## Configuration and version checks

The [comparison](../../engine/compare.go) previously treated omitted `MissingOffset` as `stop` everywhere. The new [test](../../engine/compare_test.go) failed in local mode in both directions. Comparison and consumption now use the same rule. Omission means `earliest` locally and `stop` in Confluent mode.

Built alpha.6 and the candidate from their respective sources. Copied the local pilot configuration and changed only `PollRecords` from 500 to 250. Both binaries accepted both files with `-action=check`. The candidate printed `TUNING PollRecords` and `RESULT TUNING`. Kustomize generated different ConfigMap names for the two files. This tests a tuning change, without establishing compatibility for every schema or default.

| Rendered consumer | Readiness command |
| --- | --- |
| Alpha.6 simulation with the rehearsal substitution | `-action=ready` |
| Current local pilot, standard worker and scaled worker | `-action=rollout` |
| Confluent pilot targeting alpha.6 | `-action=ready` |

Startup stayed on `-action=probe` throughout. Restore the compatible command when restoring an image. The [rehearsal](../../bench/pilot/rehearse.sh) now checks the four combinations with images, changes configuration with the sidecar and tests a candidate pointed at an unreachable loopback endpoint. It requires the old consumer to remain ready and the run report to pass before undoing the change.

## Repeating the checks

From the repository root with cached modules, these checks passed. The ordinary engine suite skips external cases without their fixtures.

```sh
go -C engine test -mod=readonly -count=1 ./...
go -C engine vet -mod=readonly ./...
kubectl kustomize bench/pilot/k8s/local
kubectl kustomize bench/pilot/k8s/confluent
kubectl kustomize deployment/confluent
kubectl kustomize deployment/scaled
kubectl kustomize deployment/confluent/preflight
```

For the longer negative control, use a temporary Go overlay replacing the 50 ms interval in `TestRolloutSilentBroker` with 5 seconds. For [the access simulator](../../engine/simulator/access_test.go), the local overlay removed only the child process's `-race` flag because cgo is unavailable. The eight simulator cases passed. Keep the standard race check in CI.

```sh
go -C engine test -mod=readonly -count=1 -v -overlay "$LONG" -run '^TestRolloutSilentBroker$' .
go -C engine/simulator test -mod=readonly -count=1 -v -overlay "$ACCESS" -run '^TestAccess$' .
go -C "$SOURCE/engine" build -mod=readonly -o "$BINARY" .
"$BINARY" -action=check "$FILE"
"$CANDIDATE" -action=compare "$PREVIOUS_FILE" "$CANDIDATE_FILE"
```

Docker's engine pipe was inaccessible, kind was absent and Git Bash could not initialize in this workspace. The script, Docker image matrix, actual rollout and rollback still need a Linux rehearsal. The platform team must verify the published digest and probe together, reader compatibility, permission checks, long repair and fresh-node recovery, and [F4 through F6](../operations/WORK-TESTS.md#f-operation).
