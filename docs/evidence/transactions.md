# Transaction visibility and retained records

**Local Kafka and simulation, 29 December 2026.** The original subscription delivered aborted and still-open records. The working tree based on `5e9a696` sets `kgo.ReadCommitted()` on every business subscription. With that setting the sidecar withheld unresolved records and later records on the same partition. Neither the SDK nor the application needs to interpret transaction markers.

## Experiment

The [test](../../engine/transactions_test.go) uses separate ordinary and transactional producers, one partition, an ordered gRPC subscription with one credit and a separate read-uncommitted control. It checks the group's next offset directly with Kafka. It uses the actual offsets assigned on produce because control records and aborted data create gaps.

The baseline ran the existing engine with a temporary test supplied through a Go build overlay. The handler acknowledged an already-aborted record and subsequently reached position 6. While a second transaction at offset 6 was still open, it also acknowledged that record and the ordinary record at 7. The broker reported group position 8 before abort. The committed-read regression test failed against that original consumer.

The candidate passed the following checks in the isolated simulator.

| Scenario | Reader with uncommitted visibility | Sidecar and committed next position |
| --- | --- | --- |
| Ordinary, committed, aborted and ordinary barrier | All four data records | Ordinary, committed and barrier. Position 6. |
| New open transaction, then a later ordinary record | Both immediately available to the control | Neither delivered while held. Position stayed at 6. Abort released only the later record. Position 8. |
| Another open transaction, then a later ordinary record | Both available to the control | Neither delivered while held. Position stayed at 8. Commit released both in order. Position 11. |

The combined simulation delivered six events and no aborted or premature ones. The ordinary record behind each open transaction waited about 1.001 seconds including the deliberate one-second hold. Treat these observations as correctness evidence only. The same run accounted for all 3,900 records in the separate M6 recovery scenario.

## Retained input

The [decoder fixtures](../../engine/input_test.go) supply Kafka record bytes directly and check the resulting protobuf after serialization. These tests do not exercise a JVM serializer or a live registry.

| Case | Local result | Admission rule |
| --- | --- | --- |
| Transfer writers 1 and 2, null and empty keys, keyed tombstone | All three cases preserved writer, datum, presence and ordered duplicate headers with null, empty and binary values. | Verify the actual framing, partition placement and reader schemas with the producer team. |
| Missing, empty, malformed, duplicate or conflicting identity headers | All nine cases rejected, including a tombstone missing its ID. | Require an approved stable source and event ID. Keep topics with unsupported historical identities out of the pilot. |
| Unknown writer, empty non-null value, truncated prefix or unknown magic byte | All four rejected. | Repair the catalog or source. The Go framing check does not validate the Avro datum itself. |

In both the simulator and Docker Kafka, an unknown writer at offset 12 preceded a valid record at 13. Two successive subscription opens both ended with FAILED_PRECONDITION. The group stayed at 11, the next offset after the last acknowledged application record. Offset 11 was a transaction marker. Reopening did not bypass the unsupported input.

## Docker Kafka result

Project `m3-65b5cd4a9c` used a disposable single broker and the race-enabled engine suite before the later catalog handshake changes. The control reader saw all four initial records, including the aborted record. The gRPC consumer received exactly `ordinary`, `committed`, `barrier`, `after-abort`, `open-commit` and `after-commit`, in that order. No unresolved or aborted record reached the handler.

| Resolution | Position while held | Position after processing | Deliberate hold | Total wait for later record |
| --- | ---: | ---: | ---: | ---: |
| Abort | 6 | 8 | 1.002 s | 1.006 s |
| Commit | 8 | 11 | 1.003 s | 1.007 s |

The original delivery test also passed with 500 publishes, 498 replays, 500 ordered deliveries and 16,884 verified records in the handoff test. All four Go packages with tests passed. The exposure to open transactions is a latency tradeoff. This run does not predict a production recovery time.

## Schema and ordering checks

After the transaction run, we added a [topic catalog ID](../design/PROTOCOL.md#catalog-id-for-a-pinned-topic) and an explicit partition-order requirement. Docker project `m4-2d0e4650f2` ran the new engine and a separate sample application using the Maven snapshot.

| Experiment | Observation |
| --- | --- |
| Change the older writer's field name from `amount` to `total` while retaining the logical catalog name and current writer | Both publish and subscribe failed at open with a catalog mismatch. The handler never ran. |
| Require partition ordering on the unordered analytics binding | The SDK rejected the open and exposed FAILED. The Go verifier later read all 132 expected records from the same group. |
| Reconnect to a peer that changes from partition ordering to unordered | A Kotlin test peer counted two zero-credit opens and only one grant. The second session failed before delivery. |
| Use matching writer sets in different input order | Go and Kotlin accepted the same ID. The sample counted 132 unique events, one rejection and one retry. |
| Repeat independent sidecar restarts | Graceful restart took 8.552 s and forced restart took 44.952 s. The original jobs resumed and recorded six distinct effects with two attempts for the interrupted ledger event. Reader failure and repair still passed. |

The packaged SDK passed all seven Kotlin tests. Its exported sources matched the working tree and the dependency check matched all eight SDK entries. The Go tests verified the fixture ID, topic scoping, digest case, renamed and changed writers, invalid pins and rejection of missing or wrong digests. The updated simulator repeated the transaction, unsupported writer and 3,900-record recovery checks successfully.

The named catalog remains an application setting. Pinned peers require exact schema strings for the complete topic writer set. A name-only peer cannot interoperate with a pinned peer. Deploy a matched application and engine together. The [follow-up JVM test](compatibility.md) covers synthetic records and reader rollback. Real cloud pins and mixed release images remain open.

## Reproduce and qualify

The following checks passed from the repository root. The dependency inventory matched all 38 Go entries.

```powershell
go -C engine test -count=1 ./...
go -C engine vet ./...
go -C engine/simulator vet ./...
go -C engine/simulator run .
go -C tools/dependencies run . -check
.\engine\test.ps1
.\sdk\test.ps1
.\sdk\verify.ps1
$sdk = Get-ChildItem sdk/build/maven/com/github/trydalv/pillion-kotlin/*/*.module
go -C tools/dependencies run . -check -sdk $sdk.FullName
```

Use Docker Desktop in Linux container mode for the isolated broker tests. Check `engine/build/test.log` for the control observations, both resolution times, `TXN_OK`, `INPUT_BLOCK_OK` and `M3_KAFKA_OK`. Check `sdk/build/test.log` for `ADMISSION_OK`, `M4_GO_OK`, `LIFECYCLE_OK` and `M4_SDK_OK`.

Independent JVM producers, long transaction stalls under load and the work environment remain qualification gates. An open transaction can hold back later records on its partition. Investigate upstream transaction duration when lag rises without deliveries. A committed read does not make downstream effects exactly once. Existing group positions and previously applied effects are unchanged when upgrading. Reconcile affected groups before switching an existing transactional workload.
