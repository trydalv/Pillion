# First local hardening results

2 January 2027 · [Plan](../project/HARDENING.md) · [Baseline](hardening-baseline.md)

These are source changes on `astra/hardening` over `4d227be`. They are unreleased. Tests used synthetic data on Windows amd64. No shared cluster or live credentials were involved.

## Regressions

Before changing runtime code, 49 of the first 53 selected JVM tests passed. The four failures reproduced the baseline. After the fixes all 53 passed. Two further tests covered terminal handler failures and a running batch during peer drain. The final run passed 55 of 55.

| Check | Observation |
| --- | --- |
| [Delivery in transit at shutdown](../../sdk/kotlin/src/test/kotlin/pillion/MessagingTest.kt) | Previously two events reached a batch handler after drain. With support negotiated, both single and batch modes now return both tokens exactly once as unstarted. With a legacy peer, both are handled. A batch already running when the peer drains completes successfully. |
| [Worker in a child JVM](../../sdk/kotlin/src/test/kotlin/pillion/WorkerTest.kt) | The default reporter previously printed the peer's description and setup exception text. Synthetic outer, nested, suppressed and handler marker strings now stay out of output. A terminal failure after three attempts exits with code 1. A custom callback received the original cause by identity. |
| [Order across runs](../../bench/pilot/src/test/kotlin/pilot/ReportTest.kt) | The same-key sequence of native offsets 100, 102, 101, 103 previously passed. It now fails. Correct order with a repeat passes. Different keys pass in key mode and fail for a reversal in the same partition under partition order. Unordered mode permits the reversal. Ties and different clocks give an inconclusive result. |
| [Returning events](../../engine/return_test.go) | In the eight-broker simulation, both client and server drains returned unstarted deliveries. The next subscription received the remaining events on attempt one. The server drain returned three of four events. |

The order test concerns the pilot report. It does not establish a delivery fault. Comparison across ordered runs currently builds a sorted list of observed records in memory. Measure heap and runtime on large mixed runs. Node identity helps distinguish clock domains. It cannot rule out wall clock corrections.

## Configuration comparison

The [engine command](../../engine/README.md#compare-configurations-offline) uses the same loader as startup. A local build returned `UNCHANGED` for identical fixtures, `TUNING` for `PollRecords` from 500 to 250, `MIGRATION` for a new ledger group and `INVALID` for a duplicate field with different case. The first two exited 0 and the latter two exited 1. The Confluent template also compared equal under `-require-cloud`. No template was applied.

[Tests](../../engine/compare_test.go) cover a changed broker, destination redirect, equivalent defaults, pin order and version, writer removal, rename, unknown inputs, redaction and a migration hidden beyond the output limit. Field coverage forces a review when the config structs change. The tool compares according to one version. It cannot determine whether two addresses reach the same cluster or whether two releases use different defaults.

## Verification

Go 1.27.5 with cached modules, from the repository root. The ordinary engine suite skips cases requiring external environments.

```sh
go -C engine test -mod=readonly -count=1 ./...
go -C engine vet -mod=readonly ./...
go -C engine build -mod=readonly -o build/sidecar.exe .
go -C tools/dependencies test ./...
go -C tools/dependencies run . -check
kubectl kustomize bench/pilot/k8s/local
kubectl kustomize bench/pilot/k8s/confluent
```

The Go inventory matched all 38 entries. Both manifests rendered with a node field on both readers. The regular simulator starts a child with `-race`, which required unavailable cgo. A temporary overlay of [leaders_test.go](../../engine/simulator/leaders_test.go) removed only that child flag. All 24 selected engine tests passed with the following command.

```sh
go -C engine/simulator test -mod=readonly -count=1 -overlay "$LEADERS_OVERLAY" -run '^TestLeaders$' -v .
```

For the JVM, used the [offline compilation procedure](hardening-baseline.md#commands-and-limits) with Kotlin 2.1.20, JDK 21.0.13.1 and JUnit Platform. Compiled current SDK and pilot sources against the unchanged generated protocol classes from alpha.4. Selected all of `MessagingTest` and `ReportTest` plus `refusedSubscriptionEndsTheProcessAfterTheOthersHaveFinished`, `mistakesInTheSetupEndTheProcess` and `terminalFailureKeepsCausesPrivateUnlessRequested` from `WorkerTest`.

## Review and remaining checks

- **Scope.** The platform team owns the Kotlin SDK change. It applies the existing [return capability](../design/PROTOCOL.md#subscribe) to batch admission. There is no new dependency, public SDK type, wire value, permission or network destination. The pilot uses the pod's own node field only for synthetic journal filenames.
- **Failure and recovery.** Unstarted records remain eligible for delivery. Work that already began can still repeat after interruption. An older SDK can start a batch during drain and print exception messages. Review those risks before reverting the worker. The previous report cannot certify order across runs.
- **Still open.** Maintainer review of batch admission and the comparison exit convention, Linux SIGTERM and timeout tests, race detection, fresh packaged SDK, load and memory checks, image/configuration pairs, Kubernetes rehearsal, candidate-only and shared Kafka outages, durable rollback and [F4 to F6](../operations/WORK-TESTS.md#f-operation). The readiness gap remains open.
