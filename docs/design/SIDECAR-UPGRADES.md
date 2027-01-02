# Upgrading the sidecar

[Architecture](ARCHITECTURE.md) · [Today's procedure](../operations/OPERATIONS.md#replay-upgrades-and-rollback) · [What we measured](../evidence/sidecar-upgrades.md)

**Decision for hardening.** Replace whole workers, one pod at a time, and go back the same way. Keep one sidecar per pod. The [local rehearsal](../evidence/sidecar-upgrades.md#with-every-change) covered a change of version and the way back. An alpha.6 subscription can [pass readiness without a Kafka reply](../evidence/hardening-baseline.md#readiness-without-kafka). Current source adds a [consumer check for broker contact and a group join](../evidence/rollout-readiness.md). The [hardening plan](../project/HARDENING.md) covers the remaining cluster tests and long repairs.

The platform decides when to upgrade or go back, and owns the credentials. Pillion checks its configuration, finishes its work when it is asked to stop and says which version runs. Applications recognize repeated events. So the sidecar needs no access to Kubernetes, does not update itself and offers no calls for administration.

## Why the whole worker

| | The whole worker | Only the sidecar |
| --- | --- | --- |
| What keeps running | The other pods. With the [template](../../deployment/confluent/worker.yaml), an old pod stays until the new one is ready. | The application, without its sidecar |
| Longest pause in consuming | Up to 0.6 s | 1.2–5.9 s |
| Events without a confirmation | None | 6–15 of about 5,750 in each run |
| The new version does not start | The old pods go on | Nothing works until the old version is back |
| A subscription that has stopped | Starts again with the application | Stays stopped |
| What it costs | Room for one more pod, and a restart of the application | New pods still get the old version, because [changing a pod](https://kubernetes.io/docs/concepts/workloads/pods/sidecar-containers/) does not change its Deployment |

The numbers come from [local trials](../evidence/sidecar-upgrades.md#results), not from a cluster.

## Before a pilot

In this order:

1. **Notice a subscription that is not open.** Up to alpha.5, an application can [receive nothing](../evidence/sidecar-upgrades.md#a-failed-upgrade-can-look-healthy) while its pod passes the health check, so a rollout goes on and replaces every pod. Now the sidecar can [say that a subscription is missing](../evidence/worker-readiness.md), which keeps the old pods, and `runWorker` ends an application whose subscription has failed. An [alert](../evidence/alerts.md#a-subscription-that-does-not-come-back) covers what happens later. Alpha.6 has it.
2. **Reconnect sooner.** Up to alpha.5, the SDK [waits too long](../evidence/sidecar-upgrades.md#reconnecting-takes-too-long) after a long interruption until it tries again. Now it [tries every second](../evidence/reconnecting.md), also in applications that only publish. Alpha.6 has it.
3. **Upgrade and go back in the regular checks.** Done. The [rehearsal](../../bench/pilot/rehearse.sh) starts with the last release, changes to the new version and goes back, all [while events flow](../evidence/sidecar-upgrades.md#with-every-change).
4. **Say which versions work together.** [Done](../operations/OPERATIONS.md#which-versions-work-together): every release should work with the one before it, in both directions, and its notes name any exception. The rehearsal also tries both mixed pairs.

Use the current source to [compare configurations offline](../../engine/README.md#compare-configurations-offline) before checking all four image and file pairs. Review every changed binding by hand on older releases. The tests at work [F4 to F6](../operations/WORK-TESTS.md#f-operation) cover a change, the way back and new credentials.

## Step by step

1. **Check the files.** Run the old and the new image with `-action check` on the old and the new configuration. This needs no network and no Secret. The new pair has to pass. If [another combination fails](../evidence/sidecar-upgrades.md#settings-that-another-version-refuses), image and configuration can only change together.
2. **Put the image and its configuration in one commit.** The template gives every configuration its own name, so each pod gets the pair that was checked, and reverting the commit brings both back. Keep anything that [needs more than a rollout](#what-needs-more-than-a-rollout) out of it.
3. **Run the [preflight Job](../../deployment/confluent/README.md#preflight-rollout-and-rollback)** in a test environment. It finds missing topics and wrong schemas, but not missing permission to read or write.
4. **Start with a service that matters little.** Check the first candidate before replacing working capacity. Use the [probe supported by the selected image](../operations/OPERATIONS.md#what-readiness-proves). Check permissions separately and verify group progress when events are waiting. An idle pod can have no partition.
5. **Go on, wait or go back.** Go back if the new version is the cause. If Kafka is down or the metrics are missing, wait, because replacing more pods does not help.
6. **To go back, restore the working revision in Git.** Argo CD [cannot roll back](https://argo-cd.readthedocs.io/en/stable/user-guide/auto_sync/) an application that it syncs automatically. Check the version, probe, subscriptions and position again. Never reset offsets. Keep the restored release as desired state until a fix is accepted. The [retention and recovery drill](../project/HARDENING.md#4-keep-a-working-rollback-for-as-long-as-needed) is still to be tested.

## What needs more than a rollout

| Change | What to do |
| --- | --- |
| A new schema version | Change the application and its sidecar in the same commit, because they compare their schemas. Every reader needs the new version before the first event is written with it, and as long as such events remain, also after going back. |
| The order of a subscription | The SDK may have to come first. See [switching to order per key](../operations/OPERATIONS.md#replay-upgrades-and-rollback). |
| Credentials | Add the new ones, roll out, then remove the old ones. After that, you cannot go back to a version that needs them. |
| How a group shares its partitions | All six alphas do it the same way. A release that changes it needs its own steps, because old and new pods have to agree in between. |
| Another topic, group, `Source` or cluster | This is a [move](../operations/MIGRATIONS.md), not an upgrade. |

Going back does not take back published events or the work of a handler. An older application can also lose something in newer events. In [our test](../evidence/compatibility.md) it read them, but without the currency.

## Not now

| Idea | Why it can wait | Look again if |
| --- | --- | --- |
| Change settings without a restart | Every setting needs its own rules. Keep configuration changes in whole-worker rollouts throughout hardening. | a pilot shows frequent changes with a measured cost |
| Replace only the sidecar | The pauses are longer, and [handlers that publish](../evidence/sidecar-upgrades.md#only-the-sidecar-has-two-more-costs) fail while it stops. | restarting applications hurts in a pilot |
