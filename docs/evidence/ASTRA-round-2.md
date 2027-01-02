# ASTRA round 2 | Pillion alpha 4

Reviewed on 2 January 2027 against `main` at `289b1c0ad374107ac8d5f7b34b05a713e44726d8` (0.1.0-alpha.4). This handoff records twelve findings. The individual findings below describe the original revision. The implementation notes record the follow-up changes and distinguish local evidence from outstanding qualification.

## Implementation status on 2 January 2027

| Findings | Change and evidence | Still to verify |
| --- | --- | --- |
| R2-01, R2-02 | [Engine tests](../../engine/recovery_boundary_test.go) cover reversed frames, separate frames with B first, commit deadlines, generation loss, cancellation and drain. The [simulator](../../engine/simulator/terminal_test.go) exercised the gRPC trailer, wait gate, uncertain metrics and unadvanced offsets in both failure modes. | Repeat on real brokers with the Kotlin client and coordinator failover. Only received results can establish a terminal decision. |
| R2-03, R2-04 | Both readers fingerprint the entire source and ID. The native reader reconstructs generated IDs from Kafka metadata for headerless records. No source name is trusted or newly reserved. [Pilot tests](../../bench/pilot/src/test/kotlin/pilot/ReportTest.kt) and [offline replay tests](../../engine/cmd/replay-plan/main_test.go) passed. | Verify the original topic ID separately before any approved recovery. |
| R2-05, R2-06 | Updates at the 1,000-position boundary preserve history. New failures at capacity stop with RESOURCE_EXHAUSTED. A different topic ID starts a fresh rejection window. Boundary tests passed. | Monitor how often group churn reaches the limit. Restarting clears process-local history. |
| R2-07, R2-08 | Journals are scoped by COUNT_RUN. The current native process must reach a full assignment cutoff. Reports split attempts, identities and native positions. Tests cover stale completion markers, duplicate identities, privacy and both C7 outcomes. The rehearsal checks the exact final line and permits receipt uncertainty only in the interruption case. | G1 establishes content parity. G2 requires independent position evidence. The SDK does not expose physical positions. |
| R2-09, R2-10 | Receipt outcomes and refusal diagnostics have separate operations. Clearing a block requires completed work after the failure. The six-partition key test passed. Both overlays rendered with two sidecars and three application images. | Check alerts on a real group, verify actual saved positions and replace both digest placeholders before deploying. |
| R2-11 | The published alpha 4 Maven artifacts passed [the package checks](../../sdk/verify.ps1). The [new gate](../../tools/release/verify-bundle.ps1) verifies the signed ZIP before upload. [CI fixtures](../../tools/release/test-bundle.sh) cover missing signatures and notices, changed bytes and bad coordinates. | GnuPG could not start in the Windows sandbox. Confirm the fixture in Linux CI and configure the release environment's SIGNING_PUBLIC_KEY. No upload was attempted. |
| R2-12 | Simulated handoff after an effect produced two deliveries with fresh tokens and one effect in a shared in-memory inbox. [The catalog test](../../engine/foreign_test.go) resumed after replacement and schema correction. [The login test](../../engine/access_test.go) resumed queued work after a client credential change. Report latency calculation now needs one fewer full-length array. | The inbox test models idempotency. It does not prove durability. Rolling upgrade, long shutdown, outage at peak load, actual secret rotation and the overnight run remain staging work. |

### Follow-up checks

Run from the root on a machine with the pinned toolchains. The Go tests and vet passed for the engine, contract, dependency tools and fixture. The new combined simulator test passed directly. All five simulator suites also passed using a temporary Go overlay to remove only the nested race flags because local Go had CGO disabled. CI retains the original race checks.

```powershell
go -C engine test -count=1 ./...
go -C engine vet ./...
go -C engine/simulator test -count=1 -run '^TestCombinedFailures$' .
go -C engine/simulator vet ./...
gradle -p bench/pilot '-PsdkVersion=0.1.0-alpha.4' test
kubectl kustomize bench/pilot/k8s/local
kubectl kustomize bench/pilot/k8s/confluent
```

All 21 pilot tests passed with Gradle 8.13, JDK 21 and the released alpha 4 SDK. Local plugin resolution used Maven Central. Docker access was denied. No real cluster, cloud, overnight, production replay or publication test was run.

### Repeated runs of the combined simulator test

`TestTerminalStream` sometimes failed with "unexpected delivery" because its first page held only A or only B. It needs both in one page. The uncertain write for A and the last failure of B only meet inside one page, and collecting several frames would test something else. The consumer can send its first fetch when it knows the position in only one of the two partitions. The [simulator test](../../engine/simulator/terminal_test.go) now refuses to open a fetch session for a single partition, so the client asks again until it names both. The engine and the checks of the token, trailer and wait gate are unchanged.

Measured on 2 January 2027 on Linux with Go 1.27.5 and four CPUs. Each run was one `TestCombinedFailures` with its own kfake cluster, four at a time. Both test binaries were built once, and a stand-in for the nested `go test` command started the engine binary.

| Variant | Runs | Result |
| --- | ---: | --- |
| Before, with a control function that only logs | 2,000 | 3 failures. Each followed a first fetch for one partition. |
| After | 2,500 | No failures |
| After, also counting refusals | 2,500 | No failures. A fetch for one partition was refused in 14 runs. |

Each of these faults, put into a copy of the engine, failed all 20 runs:

- a failed write for A replaces the last failure of B
- an unconfirmed quarantine returns before the result of B is assessed
- the trailer is missing
- the trailer has the token of A
- a new stream opens during the wait
- earlier attempts at B are forgotten

Open: this uses simulated Kafka only. The [checks on a real cluster](../project/VERIFICATION.md#round-2-combined-failures) remain.

### Review and rollback

The platform owner should review the failure precedence and the stop on retry-history overflow. The wire format and dependency versions are unchanged. The test application uses its existing Kafka client 4.3.2 to describe the configured topic in count-only mode. The release job uses GnuPG on the runner with the public key only for verification. No runtime signing capability is added. Revert the sidecar and pilot independently to their previous tested images if necessary. Start a fresh comparison with new groups when switching journal formats. Keep uploads paused if the release check fails. No throughput comparison was performed.

## Start here

The first two findings share a failure mode. The engine can decide that a handler has had its last attempt, then lose that decision when an unrelated operation fails. Test both before changing the recovery state machine. The next two findings affect what the pilot can safely record and what an operator can trust during recovery.

| ID | Suggested priority | Work | Evidence |
| --- | --- | --- | --- |
| R2-01 | High | Preserve a terminal retry when quarantine is uncertain | Isolated reproduction |
| R2-02 | High | Preserve the same decision through a commit error | Isolated reproduction |
| R2-03 | High before real topics | Keep application IDs out of count-only journals | Config probe and code trace |
| R2-04 | High before replay | Validate the entire generated ID | Direct offline reproduction |
| R2-05 | Medium | Retain live retry counts at capacity | Isolated reproduction |
| R2-06 | Medium | Decide whether rejection history survives topic replacement | Isolated reproduction, policy open |
| R2-07 | Medium before G1/G2 | Separate parity, catch-up and physical counts | Code and test review |
| R2-08 | Medium before C7 | Check both size outcomes explicitly | Code and test review |
| R2-09 | Medium | Make publication and recovery metrics interpretable | Code trace |
| R2-10 | Medium before work tests | Make B6, D8 and release selection repeatable | Static checks and partition calculation |
| R2-11 | Low before next release | Check the exact signed publication | Workflow review |
| R2-12 | Validation backlog | Exercise combined failures and sustained pressure | Open experiments |

### How to use the evidence

- **Direct** means the reviewed command or validation logic ran locally. **Isolated** means temporary Go overlay tests used extracted engine methods, real delivery/session code and stand-ins for external boundaries. Reopening meant constructing another page from the same recovery state. These probes did not exercise a real broker, gRPC stream or Kotlin client. The temporary tests are not part of this branch. Rebuild them as checked-in regressions against the actual package before fixing the behavior.
- **Code trace** means the path is reachable by inspection. Confirm the end-to-end effect in a test. **Open experiments** have no failure result yet. Do not treat a missing test as evidence of data loss.
- Preserve the [protocol](../design/PROTOCOL.md) and [recovery procedure](../operations/RECOVERY.md). Delivery can repeat. Never commit past an unfinished record in a partition. Never infer a successful commit or quarantine write from a timeout. Use synthetic records and disposable topics and groups throughout.

## R2-01 | An unconfirmed quarantine changes another record's retry limit

**Where.** [recovery.go](../../engine/recovery.go) in `server.resolve`, `carry`, `blockEvent` and `giveUp`. Follow `Tried`, `Next`, `Resolve` and `Commit` in [page.go](../../engine/internal/delivery/page.go) and `Block` in [delivery/recovery.go](../../engine/internal/delivery/recovery.go).

**Reproduce.** Adapt `TestFailedQuarantine` in [recovery_test.go](../../engine/recovery_test.go). Keep the parent context live and use the closed producer technique or inject an unconfirmed write. Start with an empty breaker, `Ordering = "none"`, a quarantine topic and credit for two records.

1. Make A partition 0 offset 0 and B partition 1 offset 0. Use a single subscription and topic ID. Seed `state.carry(B, 2)`. Apply the remembered counts with `Page.Tried` **before** `Next`. Verify A is attempt 1 and B is attempt 3.
2. Return A as `REJECT` and B as `RETRY` in one valid `Results` frame. Change only the order of results. For each order use fresh state and test both confirmed and unconfirmed quarantine.
3. Capture the error, blocked position, `p.failure`, attempts retained and all commit candidates. On a reconnectable error, rebuild from the same state using fresh tokens and record the next dispatch.

| Quarantine of A | Frame order | Observed in isolation |
| --- | --- | --- |
| Confirmed | Either | B stalls the page and is named by the failure. |
| Unconfirmed | A then B | `UNAVAILABLE`. A returns at 2. B returns at **4**. |
| Unconfirmed | B then A | `UNAVAILABLE`. A returns at 2. B returns at **1**. |

**Why.** After the breaker check, a pass over the frame carries all failures. An early return on A leaves B at 3 if B has yet to be processed. In the reverse order `blockEvent` already deleted B's count and its terminal decision lives on the abandoned page. The SDK can reopen on `UNAVAILABLE`. Neither order guarantees that the intended stop or pause reaches the application.

**Acceptance.** Make terminal decisions independent of iteration order. Preserve the terminal reason and token until the policy is applied. Simply clamping the counter could still give B another attempt. For stop, expect `ABORTED`, the `sidecar-token-bin` trailer identifying B and SDK `HandlerFailed`. For wait, require the configured pause before a fresh cycle. Leave A unresolved until confirmed. Verify no dispatch above `MaxAttempts`, no premature fresh cycle and no commit crossing either unresolved position. Also split the frame in both orders and distinguish results received by the server from those lost after closure. Retain `TestSuccessForgetsFailures` and `TestEveryFailureCounts` in [unfinished_test.go](../../engine/unfinished_test.go) as controls.

## R2-02 | A commit error can hide a terminal handler failure

**Where.** [subscribe.go](../../engine/subscribe.go) in `Subscribe` and `poll.commit`, [recovery.go](../../engine/recovery.go) in `blockEvent` and `giveUp`, and the reconnect handling in [Messaging.kt](../../sdk/kotlin/src/main/kotlin/pillion/Messaging.kt). Start with `TestCommitOutage` in [outage_test.go](../../engine/outage_test.go).

**Reproduce.** Use the two partitions from R2-01. Disable quarantine. Return success for A and a third retry for B. Make sure the page is stalled, the stream is live and the window is not draining. Intercept the commit callback, save its inputs and return a deadline error while the parent context remains live. Repeat with a successful callback.

**Observed.** Only A was offered for commit. The timeout returned `UNAVAILABLE` with `commit uncertain`. On the modeled reopen B was at **1**. The success control leaves the normal terminal path available. This demonstrates a lost failure signal. The probe found no commit past B.

**Why.** `Subscribe` calls `p.commit` before `giveUp`. Its retry flag is false on a stalled page, and a commit error returns immediately. B's attempt history was already cleared. This path deserves the same explicit priority decision as the page deadline path.

**Acceptance.** Surface B through the agreed stop or wait policy even if the independent commit is uncertain. Keep commit uncertainty observable and allow A to repeat. Assert both outcomes independently. Add cases for loss of partition ownership, an empty committable prefix, cancellation and an intentional drain. Preserve prompt shutdown and document when a closing stream cannot deliver a trailer. Finish with a broker-backed test that checks the actual group offsets, SDK exception or delay and next dispatch.

## R2-03 | Count-only mode can write a supplied ID to disk

**Where.** [Config.validate](../../engine/config.go), [encode and decode](../../engine/publish.go), [PillionClient.kt](../../bench/pilot/src/main/kotlin/pilot/PillionClient.kt), [NativeClient.kt](../../bench/pilot/src/main/kotlin/pilot/NativeClient.kt) and [Handler.count and Handler.name](../../bench/pilot/src/main/kotlin/pilot/Client.kt).

**Trace.** A copy of [local.json](../../engine/local.json) with `Source` set to `"kafka"` passed validation. An incoming event can also carry `sidecar.source=kafka` and `sidecar.event-id=customer-12345`. In count-only mode the Pillion reader treats the source string as proof of a generated position. Kotlin's `substringAfter('/')` returns the full input when the delimiter is missing. With `team/customer-12345` it returns the suffix. `Handler.count` writes this name as supplied, even though the key and value are fingerprinted. The native reader fingerprints the supplied source and ID together. That can expose part or all of an ID in the journal and produce a false mismatch. This is a synthetic example. No customer data was inspected.

**Decision.** Define how to distinguish an engine-generated identity from application headers and preserved replay headers. Reserving `kafka` for new publishers alone cannot resolve existing records. The recovery guide allows copying the original pair onto a new topic. A syntactically valid position may also come from headers. Prefer a shared, privacy-safe naming rule and explicit provenance where necessary. Keep the original identity available for business deduplication.

**Acceptance.** Run both readers with a normal pair, the two synthetic examples, a position-shaped supplied ID, a genuinely headerless record and a replay with preserved headers. Include missing halves and duplicate headers. For valid records both readers must agree. For invalid input assert an explicit consistent outcome. Scan journals, reports and logs for the full synthetic markers and their suffixes. Keep the count-only restrictions on publishing and handler controls.

## R2-04 | The offline replay check accepts malformed generated identities

**Where.** [preview](../../engine/cmd/replay-plan/main.go) and [TestPreview](../../engine/cmd/replay-plan/main_test.go). Compare [TestForeignIdentity](../../engine/foreign_test.go) and `recoveryState.identify`. The existing positive fixture uses `ab/0/7`, shorter than a topic ID emitted by the engine.

**Reproduce offline.** Run from the repository root with PowerShell and the required Go modules. The tool only previews. It does not send records.

```powershell
$sample = '{"Version":1,"Subscription":"analytics","Group":"example","Topic":"source","Partition":0,"Offset":7,"Timestamp":"2026-01-01T00:00:00Z","Source":"kafka","ID":"ab000000000000000000000000000001/0/7","Writer":"writer/1","Catalog":"v1","Reason":"HANDLER_REJECTED","Attempts":1,"Key":null,"Value":"AAAAACkOkAM=","Headers":[]}'
$valid = 'ab000000000000000000000000000001/0/7'
foreach ($id in @($valid, '/0/7', '00000000000000000000000000000000/0/7', 'not-a-topic-id/0/7', 'ab000000000000000000000000000001/0/8')) {
    $sample.Replace($valid, $id) | go -C engine run ./cmd/replay-plan -group example -subscription analytics -topic source -target target -partition 0 -offset 7 -catalog v1
    Write-Output "$id exit=$LASTEXITCODE"
}
```

**Observed.** The first four passed. The last failed because the offset differed. The fallback for a record with neither identity header only checks the suffix with `strings.HasSuffix`. The tool can therefore endorse malformed identity data before an operator handles it.

**Acceptance.** Only the first sample should pass. For generated identities require exactly three components, a nonzero 16-byte topic ID in the engine's canonical 32 lowercase hex characters and canonical decimal partition and offset matching the envelope. Add negatives for an extra segment, shortened ID, leading zero and wrong partition. Preserve the existing rules for header pairs, conflicting copies, nulls and tombstones. A well-formed ID cannot establish the approved topic incarnation by itself. Decide whether the operator supplies the expected topic ID or verifies it separately in the [runbook](../operations/RECOVERY.md). Keep preview offline.

## R2-05 | Updating one retry count at capacity erases the others

**Where.** `recoveryState.carry` in [recovery.go](../../engine/recovery.go) resets the map when `len(r.tried) >= 1000`, even for an existing key.

**Reproduce.** Carry partition 0 offsets 0 through 999 at attempt 1. Update offset 999 to attempt 2. The isolated map fell from 1,000 entries to **one**. A later lookup for offset 0 finds no history. This is a synthetic state boundary across streams. It does not require or demonstrate a single page of 1,000 records.

**Acceptance.** Updates retain all unrelated counts. Test 999, 1,000 and 1,001 distinct positions, repeated updates, successful completion, same-topic reconnect and topic replacement. Specify a bounded policy for a genuinely new position at capacity. Distinguish stale positions finished elsewhere from live ones. If the engine cannot safely retain a live count, define and expose that condition instead of silently clearing the map. Check for regression against R2-01 and R2-02.

## R2-06 | The quarantine breaker spans topic replacement

**Where.** `recoveryState.started` clears `tried` on a changed topic ID. The `Breaker` in [delivery/recovery.go](../../engine/internal/delivery/recovery.go) tracks distinct partition and offset pairs over ten seconds and survives that change.

**Reproduce.** Call `started` with nonzero topic ID 1. Record rejections for partition 0 offsets 0 through 3 at time T. At T + 1 second start the same subscription with nonzero topic ID 2 and reject offset 4. The isolated breaker tripped on the first rejection of the replacement topic. Reusing an old position could also collapse distinct failures into one.

**Decision and acceptance.** If this protects a topic incarnation, clear its history on ID change while retaining it on same-ID reconnect. If this protects a handler across all incarnations, document that policy and include topic identity when counting distinct events. Test both ID transitions, repeated positions and the exact ten-second expiry boundary. Keep the existing controls for retries and mass quarantine.

## R2-07 | A passing report can overstate what the pilot proved

**Where.** [TopicReport.compare and RunReport](../../bench/pilot/src/main/kotlin/pilot/Report.kt), [Handler.caughtUp](../../bench/pilot/src/main/kotlin/pilot/Client.kt), [NativeClient](../../bench/pilot/src/main/kotlin/pilot/NativeClient.kt) and [passes in rehearse.sh](../../bench/pilot/rehearse.sh). Extend [ReportTest.kt](../../bench/pilot/src/test/kotlin/pilot/ReportTest.kt). Use the G1 and G2 criteria in [WORK-TESTS.md](../operations/WORK-TESTS.md).

**Three independent checks to add.**

1. **Multiplicity.** Give both readers the same two distinct names. Add a second occurrence of the first name and fingerprint to just one reader. The sets still match. Repeats are printed without failing the comparison. Two Kafka records with the same business identity and content can look like a single record read twice. Report unique identities, delivery attempts and independently observed physical positions separately. Requiring equal retry counts would reject legitimate redeliveries. For G2 use a bounded per-partition reference scan when offset gaps or repeated identities make arithmetic unreliable. Mark physical coverage unverified when it cannot be measured.
2. **Freshness.** Give a previous native journal an `END`, then start a new reader without one. The report can use the old marker. Native catch-up checks current assignments, and `Handler.caughtUp` emits once. A rebalance can make that observation incomplete. Associate completion with the current run and partition coverage. Test restarts, split assignments and a partition acquired after the first marker. For a moving topic record an explicit end offset per partition at the chosen cutoff.
3. **Finality.** Give one reader a new extra event inside the ten-second grace period. The result can start with `RESULT OK, but only one...`. Unconfirmed publications can produce another qualified success. The shell currently searches for the substring `RESULT OK`. For a clean run require an exact unqualified final result or a machine-readable equivalent. Test one event inside and outside the grace period, later convergence, and a separate interruption scenario where uncertainty is explicitly allowed. A clean run must time out if the qualification never clears.

**Acceptance.** A report can establish content agreement while still declaring incomplete coverage. A clean rehearsal must wait for all required evidence. The work guide must say which result is required at each gate. Keep synthetic data separate from the count-only comparison in R2-03.

## R2-08 | The size test can pass when the smaller event is rejected

**Where.** `RunReport.describe` in [Report.kt](../../bench/pilot/src/main/kotlin/pilot/Report.kt). C7 specifies two distinct outcomes. The current `large` condition admits `REJECTED EVENT_TOO_LARGE` for any requested size at least 1,000,000. An ended run with every event rejected and both readers empty can then return before the missing-confirmation check.

**Reproduce.** Write a one-event run journal using the test helpers. Include a sent event, one `EVENT_TOO_LARGE` rejection and a run end. Leave both readers empty. Compare shapes ending in `/1000000` and `/1100000`. Also test successful delivery at both sizes. A general report with no stated expectation cannot establish the C7 boundary.

| Requested size | Required receipt | Required reader result |
| --- | --- | --- |
| 1,000,000 | One `PUBLISHED` | Both readers observe the intact event |
| 1,100,000 | One `REJECTED EVENT_TOO_LARGE` | Neither reader observes it |

**Acceptance.** Assert this pair in the test driver or pass an explicit expected outcome to the report. Reject the reversed pair, two rejections, two successes, unknown or missing receipts and an arrival after rejection. Preserve legitimate expected rejections in other scenarios. Keep requested payload size distinct from encoded event size.

## R2-09 | Metrics can hide uncertainty or imply recovery too early

**Where.** [publish.go](../../engine/publish.go) in `outcome` and the receipt loop, [telemetry.go](../../engine/telemetry.go), [subscribe.go](../../engine/subscribe.go), [recovery.go](../../engine/recovery.go), [Messaging.kt](../../sdk/kotlin/src/main/kotlin/pillion/Messaging.kt) and [the roadmap](../project/ROADMAP.md).

**Publication.** For each of `UNKNOWN_TOPIC`, `NOT_AUTHORIZED` and `NOT_AUTHENTICATED`, drive the error path with partition -1 and an assigned partition. The former can be `REJECTED` and the latter `UNKNOWN`. Both increment `refused` and skip the receipt outcome switch. An operator looking at `unknown` alone can miss uncertainty.

**Acceptance.** For each receipt count exactly one primary outcome matching what the caller saw. Retain actionable refusal reasons separately or explicitly define mutually exclusive categories and update consumers. Test mixed batches, total counts, logs, dashboard queries and alert rules together. Avoid a metric label for individual IDs or error text.

**Recovery.** The subscription loop can call `state.recovered` with a consumer and no outstanding metadata check. After a minute the blocked gauge can clear without a completed handler or commit. The SDK's `OPEN` reflects the handshake. The native pilot's `ready()` requires assignment. Neither proves the particular failed record advanced. Another pod could legitimately own it now.

**Acceptance.** Test a healthy idle topic, no assignment, transfer of ownership, a backlog with zero credit after open, a paused handler, decoding failure and disconnect. Observe the gauge, assignment, lag, last progress and readiness. Define what a local recovery signal promises and what requires group-level evidence. Avoid triggering restarts merely because a consumer has no work. The roadmap already acknowledges an alerting gap. Use these cases to specify it.

## R2-10 | Three gaps in the work-test procedure

**Where.** [WORK-TESTS.md](../operations/WORK-TESTS.md), [App.kt](../../bench/pilot/src/main/kotlin/pilot/App.kt), [Events.kt](../../bench/pilot/src/main/kotlin/pilot/Events.kt), [base workloads](../../bench/pilot/k8s/base/apps.yaml), [Confluent overlay](../../bench/pilot/k8s/confluent/kustomization.yaml) and [SDK Dockerfile](../../sdk/Dockerfile).

- **B6.** With six partitions, 1,000 default keys and a zero-based counter, `count=10` sends `key-0` through `key-9`. The standard keyed Murmur2 calculation gives partitions `1, 0, 2, 5, 3, 2, 2, 1, 1, 3`. The first key mapping to 4 is `key-14`. Verify this calculation against the actual broker and partitioner. Ten successful deliveries can satisfy the smoke test while leaving a group position missing. Keep reading from `earliest` until **each** partition has a verified saved group offset. Add a deterministic coverage step and capture the offset table before switching `MissingOffset` back to `stop`. Recheck after restart. Count alone cannot establish coverage.
- **D8.** The intentional rejection of event 500 should leave a failed comparison. Give the test its own run ID, publish enough events to include 500, and use `/report?run=ID`. Confirm exactly the expected omission in both readers and independently inspect the matching quarantine envelope, original position and reason. Clear the control with an empty `POST /handler` and run a clean follow-up with a different ID. A global report can still include the earlier expected failure.
- **Release selection.** The base uses `pillion:local`. The Confluent overlay does not replace it. The pilot build defaults to the snapshot SDK. Have the release procedure explicitly select the published sidecar digest, build the pilot with `--build-arg SDK_VERSION=0.1.0-alpha.4` for this baseline and select that pilot image. Render the overlay before deploying. Check both sidecars, every pilot container, the resolved SDK version and the running image IDs. Preserve the local rehearsal defaults.

## R2-11 | Verify the signed SDK bundle that will be uploaded

**Where.** [release.yaml](../../.github/workflows/release.yaml) builds a signed `centralBundle` and submits the ZIP. [verify.ps1](../../sdk/verify.ps1) targets `0.1.0-SNAPSHOT` and checks license files in binary and sources JARs. [reproduce.sh](../../tools/release/reproduce.sh) compares JARs from independent builds. [build.gradle.kts](../../sdk/kotlin/build.gradle.kts) configures license files for all JARs. No defective published artifact was observed.

**Gap and acceptance.** Verify the exact versioned ZIP between signing and upload, without rebuilding it. Check expected Maven coordinates and filenames, the binary, sources and documentation JARs, `META-INF/LICENSE` and `META-INF/NOTICE` in each, source content, publication metadata, signatures and checksums. Compare the digest of the checked ZIP with the file passed to the uploader. Respect the project's intentional documentation JAR contents. Exercise a good local fixture and copies with a missing notice, wrong version, missing signature and changed artifact. Each bad copy must fail before upload. Use test keys and a dry run.

## R2-12 | Combined failure experiments still needed

These are proposed experiments for the [verification plan](../project/VERIFICATION.md). Run on disposable infrastructure with known input counts. Start with one fault, add the second at a recorded point, then repeat with the order reversed where meaningful.

| Scenario | Evidence needed to close the question |
| --- | --- |
| Coordinator timeout during a terminal retry | Reproduce R2-02 through the SDK. Capture commit attempts, group offsets, final status and next attempt. |
| Quarantine unavailable while another partition exhausts retries | Run R2-01 with both frame orders and policies. Reconcile confirmed and duplicate quarantine copies by position. |
| Forced reassignment after a durable effect and before acknowledgement | Pause after an atomic inbox entry and business update, move ownership, then release the worker. Count deliveries separately from business updates. A repeated delivery must leave one applied update. |
| Rolling upgrade during a rebalance | Mix supported versions in both upgrade directions. Record assignment changes, per-key ordering, prefix commits and time to resume. |
| Slow shutdown with outstanding work | Hold a handler through drain and the termination deadline. Record returned, completed and redelivered items and ensure no unstarted item is committed. |
| Topic replacement with a schema mismatch | Recreate a disposable topic under the same name with a different ID and unsupported writer. Verify an actionable stop, the chosen breaker policy and recovery after correcting the catalog. |
| Broker outage during peak load | Combine ordered consumption and concurrent large publications. Track memory, queue depth, retries, throttling, lag and recovery under the actual pod limits. |
| Credential rotation while behind | Rotate disposable test credentials with a backlog, then restore access. Verify the expected authentication signal, no secret values in logs, bounded retries and eventual catch-up. |

**Memory baselines.** [Order per key](order-per-key.md) reports peaks of 163 and 311 MiB under different inputs. [Many publishers](many-publishers.md) reports 395 MiB with 32 streams and 900 KB events. These are separate measurements. They cannot be added or used to infer the combined peak under a 512 MiB limit.

**Measure the harness too.** Eight hours at 200 events per second gives 5,760,000 events. D10 should measure the pilot JVM during ingestion **and** report construction. `RunReport` keeps per-event columns and sorts additional arrays. Record JVM heap, container peak memory, journal size, report latency and any restarts against the pilot's 1 GiB limit separately from the engine's 512 MiB. A failed report alone does not identify which component ran out of memory.

## Verification and recommended sequence

**Local checks.** These commands passed on Windows with Go 1.27.5 at the baseline. Run from the root. The last command exercises only the named config files.

```powershell
go -C engine test -count=1 -mod=readonly ./internal/... ./cmd/replay-plan
go -C contract/go test -count=1 -mod=readonly ./session
go -C tools/dependencies test -count=1 -mod=readonly ./...
go -C bench/fixture test -count=1 -mod=readonly ./...
go -C engine test -count=1 -mod=readonly config.go config_template_test.go
```

The review also checked Go vet and the existing fuzz seeds in the limited package set. The replay example above was rerun against this commit. The full engine package could not be built offline because the local module cache lacked required versions, including gRPC 1.85.0 and OpenTelemetry 1.48.0. The broker, JVM, Kubernetes, release and cloud scenarios were not run. Keep pinned dependencies for the follow-up.

**Next changes, in reviewable groups.**

1. Add failing tests for R2-01 and R2-02 before editing recovery. Agree on terminal error precedence for live, closing and cancelled streams. Verify with the [engine suite](../../engine/test.ps1) and [SDK suite](../../sdk/test.ps1). Address R2-05 and R2-06 with separate boundary tests.
2. Settle identity provenance for R2-03 and implement R2-04's independent offline validation. Require the synthetic journal test before using count-only mode on a real topic.
3. Fix R2-07 and R2-08 together with their fixtures, then apply R2-10. Build and run pilot tests with `docker build -f sdk/Dockerfile --target pilot -t pillion-pilot:local .`. With Docker, kind, kubectl and curl available, run `bash bench/pilot/rehearse.sh` and retain the final results.
4. Specify R2-09's metric semantics before adjusting dashboards. Run the corresponding R2-12 experiments against those signals. Address R2-11 before publishing the next SDK.

For each change record the finding ID, commit, environment, command, failing control, passing regression and any remaining limitation. For broker tests include topic incarnation, partition, offset, attempt, terminal status, observed group offset and count of durable effects. Use synthetic identifiers and omit raw payloads and credentials. Close a finding only at the evidence level its acceptance check requires.
