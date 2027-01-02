# Upgrade evidence and test plan

2 January 2027 · Reviewed at `289b1c0` · [Design proposal](../design/SIDECAR-UPGRADES.md) · [Verification](../project/VERIFICATION.md) · [Tests at work](../operations/WORK-TESTS.md#f-operation)

**Current finding.** A Kotlin process has survived a sidecar restart locally. Whether it can survive an upgrade to a different released binary, a rejected configuration and a rollback under sustained traffic remains open. The next experiment should exercise two releases and verify application recovery from outside the worker.

## Existing evidence

These are earlier project results. Follow the links for their fixtures and limitations.

| Observation | Consequence for upgrades |
| --- | --- |
| [One JVM with two subscriptions](lifecycle.md) reopened after both SIGTERM and SIGKILL. In one run, elapsed times to the post-restart offset checks were 4.392 s and 45.000 s respectively. | Preserve the running application in a sidecar-only trial. Measure both useful work and committed progress. The observations include startup, publication, group recovery and polling. They do not predict a production recovery time. |
| [The same fixture](lifecycle.md) showed a failed decoder while the sidecar health probe succeeded. | Check the application's required jobs. A restored process can be healthy with no working subscription. |
| [The Kubernetes rehearsal](kubernetes.md) restarted a killed native sidecar independently. Across a sequence of faults, 189 publications had `UNKNOWN` receipts. An independent client found 20 of those events in Kafka and 169 absent. | Account for each uncertain ID. Resending all 189 would risk duplicates. Treating them all as delivered would hide omissions. The run combined multiple failures. |
| [The compatibility fixture](compatibility.md) let an older reader resume with the expanded catalog. The original catalog stopped at a newer writer. [The simulator](../../engine/rollback_test.go) held all seven committed positions at 1 and advanced them to 2 after restoration. | Keep retained writers available and check business meaning. The older reader omitted currency. Both configurations used the same engine binary. |
| [Foreign event identity](foreign-events.md) includes topic ID, partition and offset. [Leader changes](leader-change.md) already recover within one cluster. | Distinguish ordinary broker recovery from a topic copy or cluster migration. A copied event may acquire a different identity. |

## Local checks for this review

Run from the repository root in PowerShell. These checks use local files, render placeholder manifests without applying them and disable Go module downloads for the test run.

```powershell
kubectl kustomize deployment/confluent
kubectl kustomize deployment/confluent/preflight
kubectl kustomize deployment/scaled
$env:GOPROXY = 'off'
$env:GOTOOLCHAIN = 'local'
$env:GOCACHE = Join-Path $env:TEMP 'go-build'
go -C engine test -mod=readonly -count=1 ./internal/delivery github.com/trydalv/kafka-tcp-sidecar/contract/session
```

- All three renders succeeded with kubectl v1.36.1 and Kustomize v5.8.1. The worker, preflight and scaled worker referenced the same generated ConfigMap. The Job and worker referenced the same example image and Secret names. The fixed worker rendered with zero replicas, `maxSurge: 1`, `maxUnavailable: 0` and a local sidecar readiness probe. The scaled overlay also rendered its separate bootstrap address, topic and group settings.
- Both packages passed with Go 1.27.5 on Windows amd64. The [delivery tests](../../engine/internal/delivery/page_test.go) exercise safe progress through gaps. The [session tests](../../contract/go/session/window_test.go) cover drain, capacity, invalidation and reconnect behavior.
- No image upgrade, live reload, Kafka integration test, Argo CD sync, KEDA run or Confluent Cloud operation took place in this review. Rendering the preflight manifest does not execute the Job.

## First proposed trial

Use the [pilot](../../bench/pilot/README.md) in a disposable environment. Keep any new harness under `bench/`. Use synthetic records, isolated topics and local test credentials. Keep the [work-environment exercises](../operations/WORK-TESTS.md) with the maintainer. Never apply the unmodified examples to a live cluster.

1. Select two actual released digests, A and B. Record the application image, SDK version, configuration, writer set, group, partition count, ordering and permitted rollback target. Confirm that both releases can open the same bindings. Keep the application image fixed for the first comparison.
2. Start with one worker. Establish a baseline, then repeat with a second worker and several partitions. Include a hot key, an idle replica, unstarted deliveries and a handler that publishes before returning. Keep autoscaling disabled for the baseline.
3. Run an independent source ledger and observer across the entire trial. Track source and event ID, sequence per key, caller receipt, actual destination, handler attempt, applied test effect and committed position. Keep payloads and secrets out of logs and committed results.
4. Run A to B and B to A with traffic flowing on the same group. First roll whole pods. In a separate experiment replace only the sidecar, recording the application process identity and restart count. Inject a candidate failure before activation and another after first live work.
5. Keep the observer running through recovery and catch-up. Check the last event before the change and the first after it on every affected partition. Send a fresh sentinel through every required binding after rollback. Repeat each scenario and publish the run count, range and environment.
6. Compare time to first receipt, first successful handler, first confirmed commit and full catch-up. Record the longest publication gap, reconnects, rebalances, unknown receipts, repeated attempts, duplicate effects, memory, CPU and peak broker connections. Separate recovery delays from normal idle time.

## Failure cases to qualify

All rows below are proposed tests. Use [F4 through F6](../operations/WORK-TESTS.md#f-operation) for the corresponding work-environment rollout, rollback and credential exercises.

| Case | Inject or change | Required observation |
| --- | --- | --- |
| Candidate rejection | Invalid JSON, duplicate setting, wrong pin, unavailable image or failed registry at cold start | Reject the candidate before live use. Verify an existing healthy worker continues and the platform reports the cause. |
| Wrong destination | Valid credentials and matching schema on an unintended cluster or topic | Detect the identity mismatch before a business write. No topic is created. |
| Permissions | Topic metadata visible but write or group access denied | Distinguish limited preflight success from failed operational access. Avoid a false promotion. |
| SDK compatibility | Unexpected ordering, unsupported catalog or new frame on an old peer | Refuse incompatible work before dispatch. Verify a terminally failed job is restored explicitly after repair. |
| Live publishers | Idle long-lived stream, full batch, interrupted callback or lost receipt | Bound drain time. Preserve confirmed receipts and reconcile all uncertain IDs. Never replay a partially successful batch wholesale. |
| Consumer handover | Slow handler, returned unstarted work, crash after effect, rebalance during commit | Commit only the resolved prefix, reject stale tokens and preserve the requested order. The test sink tolerates repeated attempts. |
| Retry state | Retire a worker after a failed attempt and again after a blocked event | Report any reset of in-memory attempts or breaker history. Avoid an upgrade loop that repeatedly runs a failing handler. |
| Shared outage | Broker, coordinator or monitoring unavailable during rollout | Compare stable and candidate behavior. Pause on insufficient evidence. No repeated rollback or dependency-driven restart storm. |
| Live settings | Two revisions arrive during the same poll, one invalid. Restart after rejection. | Preserve the current page deadline, reject stale changes and recover a valid baseline on cold start. A rejected file cannot break the active probe. |
| Credential rotation | Overlap credentials, verify new connections, then revoke old credentials in the fixture | Prove cold startup and renewal. Exclude any rollback target requiring the revoked credentials. |
| Schema rollback | Write a new retained version before restoring the old reader | Keep required writers and verify field meaning. Refuse an unsafe fallback and preserve the group's progress. |
| Topic cutover | Delay one publisher on the old route, then lose a receipt at the boundary | Hold the cutover until writers and uncertain outcomes are accounted for. Verify both topics, downstream order and scaler configuration. |
| Cluster migration | A copied topic, mismatched schema IDs or unsynchronized offsets | Block promotion until history, identity, offset and registry checks pass. Demonstrate a separate recovery plan for writes after promotion. |
| Resource and lifecycle limits | Saturated worker, unavailable broker and a handler that consumes the shutdown budget | Record peak surge costs, forced exits, replays and caller-visible errors. Verify the next worker resumes. |

## Decision after each trial

**Stop on a correctness failure.** Investigate any missing confirmed event, false success, unexpected destination, commit past a gap, accepted stale token, forbidden ordering violation or duplicate business effect in the idempotent fixture. A redelivery alone is compatible with at-least-once delivery. Reconcile every unknown publication independently.

**Pause on missing evidence.** A quiet subscription can be healthy and a candidate may have no partition. Use isolated synthetic checks and compare per-partition progress where backlog exists. Do not promote a candidate solely because its local listener answers. A shared outage cannot identify a regression by itself.

**Verify the fallback.** Confirm the actual application and sidecar versions, active configuration, credential validity and retained writer coverage. Require a working publication path and all required subscriptions after restoration. Do not reset offsets to make a test pass.

**Report the remaining tradeoffs.** The [current shutdown sequence](../operations/OPERATIONS.md#what-readiness-currently-proves) shares the pod grace period with the application. [Native sidecar termination](https://kubernetes.io/docs/concepts/workloads/pods/sidecar-containers/) can leave little time after the application exits. Measure this under failure. Use pilot results to set interruption budgets, observation windows, surge limits and rollback criteria before automating a fleet rollout.
