# Kotlin subscription lifecycle, 29 December 2026

**Local result** — One Kotlin worker resumed both subscriptions after two independent Go sidecar restarts. An explicit application drain still stopped both jobs. A failed decoder remained visible while the sidecar reported healthy. The pilot needs application readiness wiring and a repeat with a second worker.

The working tree was on `feature/m3-delivery-engin` based on `dbcc9b1`. These results include uncommitted work. They apply to one disposable Kafka broker, one partition, the synthetic transfer catalog and a local Maven snapshot. No company credentials or cloud endpoints were used.

## Reproduce

Run from the checkout root with Docker Desktop in Linux container mode and the repository Go toolchain.

```powershell
.\sdk\test.ps1
.\sdk\verify.ps1
go -C engine test -count=5 -run 'TestSubscription(Retiring|Exclusivity)$' .
go -C engine test -count=1 ./...
go -C engine vet ./...
go -C contract/go test -count=1 ./...
go -C engine/simulator run .
go -C tools/dependencies run . -check
$sdk = Get-ChildItem sdk/build/maven/com/github/trydalv/pillion-kotlin/*/*.module
go -C tools/dependencies run . -check -sdk $sdk.FullName
```

The SDK script replaces `sdk/build/test.log` on each run. The [fixture](../../sdk/sample/src/main/kotlin/Lifecycle.kt) starts after the original sample and Go consumer have each processed 132 records. One JVM retains a single subscriber client and both jobs. Ledger uses partition ordering and analytics runs unordered. Fresh publisher clients send the sentinels without resubmitting uncertain writes. The [observer](../../engine/cmd/verify-sdk/main.go) reads committed next offsets directly from Kafka without joining either group.

## Baseline and fix

With the new restart fixture and the original SDK and engine, Docker project `m4-3d23e1fa8e` passed the original 132-event checks. Both groups reached 133. On SIGTERM the ledger job returned before the application signalled shutdown. The fixture failed with `ledger subscription returned during sidecar-only shutdown`.

The [SDK](../../sdk/kotlin/src/main/kotlin/pillion/Messaging.kt) now keeps the application job alive across a clean peer drain and retryable RPC loss. A new session recreates the delivery window and handler scope. The [engine](../../engine/subscribe.go) reserves the binding through consumer cleanup and distinguishes a closing owner from a live competitor. No protobuf or dependency change was needed.

Docker project `m4-753e17569b` passed the original sample, all six Kotlin tests, the restart checks and the artifact comparison. Each offset below is the next record to process.

| Observation | Ledger | Analytics | Check |
| --- | ---: | ---: | --- |
| Initial sentinel completed | 133 | 133 | Both streams OPEN. Competing and missing bindings failed on a separate client. |
| SIGTERM, new sidecar and first crash sentinel attempt | 133 | 134 | Both streams went through RECONNECTING to OPEN. Ledger created its effect and waited before acknowledging. Analytics continued. |
| SIGKILL, new sidecar and final sentinel | 135 | 135 | Ledger retried the interrupted event. Both jobs remained active until the local stop signal. Both then reported STOPPED. |
| Broken application decoder | 135 | 135 | Ledger reported FAILED and the exception reached the caller. The independent local health probe succeeded. |
| Correct decoder explicitly restarted | 136 | 135 | The same ledger event was delivered. Analytics remained intentionally stopped. |

Elapsed time from the stop request to the corresponding post-restart offset check was **4.392 s** for SIGTERM and **45.000 s** for SIGKILL. These single observations include startup, publication, group recovery and polling. They do not establish a recovery objective or isolate any one delay.

The crash occurred after ledger created an exclusive file and before its first handler returned. There were two attempts for that event and six distinct effects across three events and two bindings. The fixture checks the expected source and uses one marker per binding and event ID. This simulates idempotency for a surviving application. Real handlers must protect their own effects against redelivery.

## Other checks and limitations

- The Kotlin tests exercised overlapping peer and application drains, interruptible backoff, local duplicate registration, terminal RPC failures, cancellation during handling and a handler's own UNAVAILABLE exception. That exception reached the caller without an automatic retry.
- The Go ownership tests passed five repetitions. A loopback gRPC test proved live exclusivity and a new session after release. A controlled ownership test held the previous registration during cancellation and drain and verified UNAVAILABLE without takeover. The timing of real overlapping Kafka cleanup still needs a multi-worker test.
- The Go engine and contract tests and engine vet passed. The package matched the checkout and the dependency inventories matched 38 Go and eight SDK entries. Native Windows race detection was unavailable with CGO disabled and no C compiler.
- The separate Go simulator passed the added capacity check. A stream opened at zero, restored one credit and returned to zero mid-page. It accepted the outstanding success, committed 1 and expired after 10.003 s without another delivery. The replacement resumed at 1 and committed 2. The recovery run accounted for 3,900 source records, 3,899 processed and one distinct quarantine, with two quarantine copies and one replay. Repeat the extended M6 test on real brokers. The SDK Docker run uses its own Kafka fixture.

For long pauses, drain and release the subscription before the page deadline. Reopen when the application is ready. A zero window does not extend the processing budget. See the [remaining lifecycle checks](../project/VERIFICATION.md#subscription-lifecycle) and [next local experiment](../project/VERIFICATION.md#input-compatibility).
