# Checks before hardening

[Plan and acceptance tests](../project/HARDENING.md) · [Earlier rollout rehearsal](sidecar-upgrades.md#with-every-change)

**2 January 2027, commit `7e49f99`.** Local Windows amd64, Go 1.27.5, JDK 21.0.13.1, Kotlin 2.1.20 and kubectl 1.36.1. The [engine](../../engine/) and SDK sources match the alpha.6 tag. The tests below used synthetic inputs. No live cluster, credentials or application data were used.

## Readiness without Kafka

A new worker stayed ready at **all eight samples from 0 through 35 seconds** even though its broker never replied. The engine logged `kafka_unreachable` at 11 seconds. The subscription stayed open and delivered no further frame. This exceeds the worker template's 30 seconds of minimum readiness. It establishes a gap in the signal, without claiming an actual pod was removed.

To repeat, extend [the readiness test](../../engine/readiness_test.go) temporarily with this setup. Use a Go overlay to keep the checked-in test unchanged.

1. Listen on a free loopback TCP port. Accept and read the first request byte, then withhold every reply. Leave the listener open. Use `config(t)` with this broker and only `ledger`.
2. Use `start`, serve `s.rpc()` on another loopback port and check that `probe(address, subscriptionsOpen)` fails before the stream opens.
3. Call `subscribe` with capacity for one record and 1 MiB. Require `Opened` and a byte at the broker. Fail on another frame or stream termination. Check the same probe immediately and every five seconds for 35 seconds. Use a 50-second context.

The [subscription](../../engine/subscribe.go) calls `setOpen` after sending `Opened`. Positive capacity starts [topic discovery](../../engine/recovery.go) later, which can retry while the stream remains open. The regular test also verifies that a sidecar with no configured subscriptions is ready. Neither case establishes a successful publish.

## What validation misses

Built each tagged engine from source, using its matching contract. Ran each binary with `-action=check` on the same files. Only one setting changed per variant of [local.json](../../engine/local.json).

| Input | alpha.5 | alpha.6 |
| --- | --- | --- |
| Original file | Pass | Pass |
| `PollRecords` from 500 to 250 | Pass | Pass |
| `ledger.Group` from `local-ledger` to `local-new-ledger` | Pass | Pass |
| Extra `pollrecords` alongside `PollRecords` | Reject | Reject |
| [Confluent template](../../deployment/confluent/config/sidecar.json) as supplied | Pass | Pass |

The group change could start a different consumption history. Both files are valid. Separately, alpha.5 returned `unknown action` for `-action=ready` on the original file. Keep the probe with the version being restored. These were offline checks of locally built binaries. The template still contains placeholders.

The [access simulator](../../engine/simulator/access_test.go) gave a limited identity describe access alone on one topic. The [topic check](../../engine/access_test.go) did not flag that topic, while consumption and publication were denied. Treat preflight as one input to the rollout decision.

## Shutdown and logging

Using a loopback gRPC peer with the current [Messaging](../../sdk/kotlin/src/main/kotlin/pillion/Messaging.kt) source, advertise `returns_unstarted=true`, no ordering and one handler. Prepare one delivery on positive capacity. Complete the application's stop signal, wait for the client's drain frame, then release that pending delivery. Record starts and the returned outcome before replying `Drained`. This models a delivery already in flight when the application asks to stop.

| SDK entry point | Handler starts per trial | Outcome in all three trials |
| --- | --- | --- |
| `subscribe` | 0 | `PROCESSING_NOT_STARTED` |
| `subscribeBatch` | 1 | `PROCESSING_SUCCESS` |

Single handlers check for drain before starting. The batch path acquires a permit and invokes the handler without that check. This is a controlled scheduling case. It does not measure how often it occurs on SIGTERM or establish lost events.

In a separate JVM, use the existing [failure peer](../../sdk/kotlin/src/test/kotlin/pillion/MessagingTest.kt) with one event and [runWorker](../../sdk/kotlin/src/main/kotlin/pillion/Worker.kt) with its default reporter. Throw a synthetic exception with a second exception as its cause. After three attempts the process exited with code 1. Standard error contained both marker messages. A setup failure also printed nested text. This came from the worker's default reporter in the application process. The test used a simulated peer in place of the engine.

## Order across runs

The [pilot report](../../bench/pilot/src/main/kotlin/pilot/Report.kt) checks order within each run. To repeat, use the [report test](../../bench/pilot/src/test/kotlin/pilot/ReportTest.kt) journal format. Make two complete runs A and B with two confirmed events each, one key, `key` ordering and intact values. Use one native partition with offsets 100 to 103 for A0, A1, B0, B1 respectively. In each trial write Pillion observations in the order below with strictly increasing times in one journal. Call `RunReport(directory).text()` for all runs.

| Observed order | Corresponding offsets | Actual result |
| --- | --- | --- |
| A0 A1 B0 B1 | 100 101 102 103 | `RESULT OK` |
| A0 B0 A1 B1 | 100 102 101 103 | `RESULT OK` |
| A1 A0 B0 B1 | 101 100 102 103 | `RESULT CHECK` |

The second row is a false pass for a reversal across runs sharing a key. This demonstrates a reporting gap. It gives no evidence that Pillion actually reordered events in the previous rehearsal.

## Deployment checks

All five overlays rendered offline. Since [the shared pilot manifest](../../bench/pilot/k8s/base/apps.yaml) changed, **both** the local and Confluent pilot consumers now use `-action=ready`. The earlier concern about the missing Confluent probe is closed for the rendered files.

| Rendered workload | What was present |
| --- | --- |
| Both pilot consumers | Application HTTP readiness plus sidecar readiness every 2 seconds. No explicit `minReadySeconds`. |
| Pilot publisher | Application readiness. It shares a configuration with the consumer and opens no subscription. |
| Confluent and scaled workers | Sidecar readiness every 5 seconds, failure threshold 2, `minReadySeconds: 30`, `maxUnavailable: 0`, `maxSurge: 1`. |
| Confluent preflight | Separate Job with `-action=preflight`. |

The [pilot client](../../bench/pilot/src/main/kotlin/pilot/PillionClient.kt) calls `Messaging.subscribe` directly. The [rehearsal](../../bench/pilot/rehearse.sh) disables consumption, expects a stalled rollout, checks the old pod and explicitly invokes `rollout undo`. That tests a missing subscription. It does not exercise an open stream with an unreachable broker, the full `runWorker` shutdown path or sustained recovery through Git.

## Commands and limits

From the repository root with cached dependencies, these passed. External integration cases that require their own environment remain separate.

```sh
go -C engine test -mod=readonly -count=1 -run '^TestReadyWhenEverySubscriptionIsOpen$' .
go -C engine test -mod=readonly -count=1 ./internal/delivery github.com/trydalv/kafka-tcp-sidecar/contract/session
go -C engine test -mod=readonly -count=1 ./...
kubectl kustomize bench/pilot/k8s/local
kubectl kustomize bench/pilot/k8s/confluent
kubectl kustomize deployment/confluent
kubectl kustomize deployment/scaled
kubectl kustomize deployment/confluent/preflight
```

These command patterns describe temporary fixtures under `bench/build`. The overlays and JVM drivers are local experiments. Turn them into permanent regression tests during hardening.

```sh
go -C engine test -mod=readonly -count=1 -v -overlay "$READY_OVERLAY" -run '^TestConfirmSilentBroker$' .
go -C engine/simulator test -mod=readonly -count=1 -overlay "$ACCESS_OVERLAY" -run '^(TestAccess|TestCombinedFailures)$' .
go -C "$TAG_SOURCE/engine" build -mod=readonly -o "$BINARY" .
"$BINARY" -action=check "$FILE"
java -cp "$COMPILER" org.jetbrains.kotlin.cli.jvm.K2JVMCompiler -no-stdlib -no-reflect -jvm-target 21 -cp "$CP" -d "$CLASSES" $SOURCES
```

- `TestCombinedFailures` passed unmodified. The standard `TestAccess` child process required `-race` and cgo was unavailable. Removing only that flag in the temporary overlay let both tests pass. Race detection remains open.
- JUnit Platform ran `MessagingTest` and `ReportTest` against current SDK and pilot source. **49 passed, none skipped.** The offline build used only the generated `sidecar/v1` classes from the cached alpha.4 SDK jar. `git diff --name-only v0.1.0-alpha.4 HEAD -- '*.proto'` was empty. This does not verify a fresh Gradle build, the packaged alpha.6 SDK or Unix signal handling.
- Docker access was unavailable and kind was absent. The [existing Kubernetes run](sidecar-upgrades.md#with-every-change) was not repeated. Argo CD reconciliation, fresh-node rollback, extended retention and [F4 through F6](../operations/WORK-TESTS.md#f-operation) still require separate evidence.
