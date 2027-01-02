# Hardening before the pilot

[Roadmap](ROADMAP.md) · [What we confirmed](../evidence/hardening-baseline.md) · [Upgrade procedure](../design/SIDECAR-UPGRADES.md)

**Direction as of 2 January 2027.** Keep one sidecar per pod. Roll out the application, sidecar and configuration together. The platform owns promotion and rollback in Git. Pillion needs no updater, Kubernetes access or live administration API. Defer dynamic configuration. Revisit it only if a pilot shows that ordinary rollouts are a recurring problem.

The first objective is to keep a known working release usable even when a fix takes weeks. The second is to catch changes that look harmless in a file but change where events go. [Local results](../evidence/hardening-local.md) cover the first regression tests and the offline comparison. [Consumer rollout tests](../evidence/rollout-readiness.md) cover broker contact, group joins and a shared outage. Image, cluster and long repair checks remain open.

## 1. Make the tests catch a bad release

- **Shutdown.** Reproduce the [delivery crossing a drain](../evidence/hardening-baseline.md#shutdown-and-logging) for single and batch handlers. Once drain wins, start no new work. Finish work already running within the grace period. With a capable peer return every unstarted token once as `PROCESSING_NOT_STARTED`, after drain, without charging an attempt or advancing the offset. Exercise both drain directions, a busy handler, cancellation, a peer without the capability and expiry of the grace period. Verify redelivery and the attempt count on the next worker.
- **Worker logs.** Make the default failure report useful without printing arbitrary exception text or nested and suppressed causes. Keep the original exception available to the application's explicit callback. Test with synthetic markers in each place, including a handler that fails three times. Verify the process still exits on a terminal failure.
- **Order across runs.** Use the native reader's partition and offset for each event ID as the reference, across publishers and runs. Check first handling per key, or per partition for partition order. Keep repeats, missing events, unknown receipts and unordered mode separate. Require a reliable observation order. If clocks on different nodes cannot establish it, use a common observer or mark the result inconclusive. The [four-event counterexample](../evidence/hardening-baseline.md#order-across-runs) must fail and its ordered control must pass.

## 2. Compare configurations before deployment

Build a small offline tool for the platform team and CI. Reuse the engine's strict loader and effective defaults. Start with two rendered configuration files. Use existing release checks for image compatibility. The tool must never fetch secrets, open a network connection, modify files, create topics or deploy anything.

| Difference | Required decision |
| --- | --- |
| Whitespace, map order or a documented equivalent default such as omitted `OnFailure` versus `stop` | No effective change |
| `PollRecords` or `PageSeconds` | Ordinary rollout candidate. Review handler time and memory limits. |
| Ordering, failure policy, missing offsets, listeners, observability endpoints, writer pins or catalog | Review the affected bindings, SDK, access and reader compatibility before proceeding. |
| Changed bootstrap address | Hold until an independent authenticated check confirms the same Kafka cluster ID. An address alone cannot establish identity. |
| Destination or input topic, group, `Source`, quarantine route or different cluster | Stop the ordinary rollout. Require a [migration plan](../operations/MIGRATIONS.md) with a way back. |
| Invalid input, unsupported setting or unknown default for either version | Stop and explain the uncertainty. Never silently ignore the difference. |

Match destinations and subscriptions by logical name. Show additions and removals, including a rename, and all affected bindings. Several differences take the strictest decision. Return deterministic, bounded results with stable field paths and reasons. Never echo raw input, credentials, URLs or arbitrary parser messages. Test redaction on malformed input too. Propose exit codes for ordinary change, review, migration and invalid input only after agreeing the CI contract.

Run `-action=check` with **both images against both files**. Require the current pair and the proposed pair to pass. If either mixed pair fails, keep the image and file inseparable in both directions. Check the probe command and the application/SDK pair separately. A version can accept the file and reject the probe. Treat version-dependent defaults conservatively.

Acceptance tests include the [two valid files with different groups](../evidence/hardening-baseline.md#what-validation-misses), a same-name destination redirected to another topic, a bootstrap change, a removed writer still needed by readers, equivalent defaults, duplicate fields with different case and several changes together. A clean comparison still needs preflight and a rollout check.

## 3. Keep a bad candidate from replacing a working pod

Keep process liveness independent of Kafka. Keep the existing stream check explicit. Test a separate rollout condition that Kubernetes or the platform actually enforces **before** old capacity can be removed. An alert after promotion is too late. Readiness alone cannot prevent a new consumer from joining its group and processing events.

1. Run preflight with the candidate's configuration and identity. Check the expected cluster, registry, schemas and topics. Test read, group and write permissions separately in an isolated environment using synthetic traffic. Never send test records to a business topic.
2. For a new worker require the expected subscriptions to open and evidence of successful broker contact for this configuration. Check progress when work is available. Include quiet topics and a surplus worker with no partition. For a publisher use a confirmed synthetic write in the test environment. An empty subscription list proves nothing about writes.
3. Start with one candidate and keep existing capacity. Compare its errors, progress and receipts with the working revision. Test the [silent broker](../evidence/hardening-baseline.md#readiness-without-kafka) longer than the availability window. A candidate-only failure must hold promotion. If both revisions lose Kafka or evidence is missing, pause and investigate. Avoid repeated restarts or rollbacks during a shared outage.
4. Rehearse with the deployment's real probe timing, SDK worker lifecycle and more than one replica. Include bad credentials, blocked topics, a handler running past shutdown, rolling back a schema change and a broker outage during replacement. Record group positions, retries, repeats, ordering and every receipt. A rollout timeout must trigger an operator decision. Test that rollback actually happens when requested.

## 4. Keep a working rollback for as long as needed

Keep a **last known good Git revision per workload and environment** in the platform's release records. This is the cached value. Do not rely on pod memory, an image already on a node or a limited rollout history.

- Before rollout record the immutable application and sidecar image digests, SDK and probe versions, rendered configuration and its content hash, deployment settings, schema pins, cluster identity, routes, group and versioned credential references. Keep secret values out of Git. Retain the images and everything needed to recreate the configuration through cleanup and pruning.
- Keep the candidate separate. Advance the known good reference only after explicit acceptance with progress and compatibility evidence. A failed rollout or another failed fix must leave it untouched. Retain the previous fallback until the replacement has a verified recovery path.
- If the candidate fails, restore the compatible release in desired Git state and verify reconciliation. Keep it there until a corrected release is accepted. No automatic retry of the failed revision, expiry timer or offset reset. Reverting software cannot undo published records or handler effects.
- During a long repair, check that images can still be pulled, readers handle every retained schema and credentials still work. Rotate credentials through a tested compatible reference. Never revive a revoked key. If a prerequisite is missing, hold the rollout and prepare a compatible recovery release. Keep any healthy workers running.

**Proof required.** Roll A to a broken B, restore A, then reject a broken C. Reconcile again, prune unneeded objects, rotate test credentials and replace a pod on a fresh node without a warm image cache. Verify A still starts, reads backlog and publishes, using the expected versions and group. Exercise an unavailable image or registry and an incompatible reader as negative controls. Only a verified D may replace A as the known good release.

## Evidence required before promotion

Record commands, versions, topology, duration, outcomes and unresolved risks with each change. Repeat the [rehearsal](../../bench/pilot/rehearse.sh) locally, including configuration changes. Then the maintainer runs [F4 through F6](../operations/WORK-TESTS.md#f-operation) with Argo CD and Confluent Cloud plus the extended recovery drill. Keep local, simulated and shared-cluster results separate. No live rollout is authorized by this plan.
