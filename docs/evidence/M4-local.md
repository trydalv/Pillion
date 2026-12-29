# M4 local Kotlin SDK evidence

This work builds on the M3 engine in the same checkout. See the [SDK guide](../../sdk/README.md) for application code and [local engine evidence](M3-local.md) for broker assumptions.

This page records the original M4 checks. See the [follow-up lifecycle experiment](lifecycle.md) for independent sidecar restarts, observable subscription state, interrupted processing and decoder recovery.

## Reproduce

Run `.\sdk\test.ps1` from the repository root with Docker Desktop using Linux containers. The test uses Gradle 8.13, JDK 21, Kotlin 2.1.20, Avro 1.12.0, grpc-kotlin 1.4.1, the generated v1 bindings and the Go M3 engine. The sample resolves `com.github.trydalv:sidecar-kotlin:0.1.0-SNAPSHOT` from a local Maven repository separate from its application build. No package is published externally.

## Fault injection

The SDK Gradle test task passed both test methods. A loopback gRPC peer drops a publish stream after receiving a submission. The test checks a single unknown result and exactly one attempted submission. It also forces the first subscription open to fail, checks reconnect, cancels an unfinished handler and checks that no result was sent. The next stream processes the same identity and drains. A separate test checks absent and empty data and an unknown publication enum.


## End-to-end run

The first Docker run completed successfully. The plain Kotlin application opened a loopback connection to the Go sidecar and published a v1 transfer, 130 v2 transfers, a tombstone and an invalid event. The invalid event was rejected. The ordered ledger subscription requested one retry for the first delivery and verified the v2 reader default for the v1 value. It drained and reopened the subscription, then verified the explicit v2 values and trace header values through the typed API. The application reconciled 132 identities.

A [separate Go client](../../engine/cmd/verify-sdk/main.go) read the same topic through an independent logical subscription and verified the sequence, metadata, v1 wire bytes and tombstone. The local Maven repository contained the binary and sources JARs, POM and Gradle module metadata.

```text
M4_KOTLIN_OK unique=132 rejected=1 retry=1
M4_GO_OK verified=132
M4_SDK_OK
```

Comparing the exported sources against the working tree showed that the first build had captured the SDK before the single-publish drain fix. The second run passed both Kotlin tests and repeated all three end-to-end results. The extended fault test preserved a published receipt across a drain failure and returned one confirmed and one unknown result for a partially acknowledged batch. No submission was retried. Windows PowerShell 5.1 ran `sdk/verify.ps1` and reported `M4_ARTIFACT_OK 0.1.0-SNAPSHOT`. It compared both packaged Kotlin sources with the checkout and checked that the Maven files were present.

## Scope

The restart test reopens a subscription after a clean drain. Handler cancellation and reconnect are tested separately using a fault-injecting peer. The sample uses a disposable broker, synthetic catalog and in-memory identity set. It does not validate production serializer conventions, real credential rotation, durable deduplication, pod restarts or high-throughput performance. M5 and M6 remain separate gates.
