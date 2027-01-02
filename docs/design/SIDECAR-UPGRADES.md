# Upgrading the sidecar

[Architecture](ARCHITECTURE.md) · [Today's procedure](../operations/OPERATIONS.md#replay-upgrades-and-rollback) · [What we measured](../evidence/sidecar-upgrades.md)

**Proposal for discussion.** Replace whole workers, one pod at a time, and go back the same way. Between real releases on simulated Kafka, this [lost nothing](../evidence/sidecar-upgrades.md#results). A failed upgrade can look healthy up to alpha.5. A new check changes that, but it has to run on a cluster and be released [before a pilot](#before-a-pilot), and everything bigger [can wait](#not-now).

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

1. **Notice a subscription that is not open.** Up to alpha.5, an application can [receive nothing](../evidence/sidecar-upgrades.md#a-failed-upgrade-can-look-healthy) while its pod passes the health check, so a rollout goes on and replaces every pod. Now the sidecar can [say that a subscription is missing](../evidence/worker-readiness.md), which keeps the old pods, and `runWorker` ends an application whose subscription has failed. An [alert](../evidence/alerts.md#a-subscription-that-does-not-come-back) covers what happens later. It still has to be released.
2. **Reconnect sooner.** Up to alpha.5, the SDK [waits too long](../evidence/sidecar-upgrades.md#reconnecting-takes-too-long) after a long interruption until it tries again. Now it [tries every second](../evidence/reconnecting.md), also in applications that only publish. It still has to be released.
3. **Upgrade and go back in the regular checks.** The [rehearsal](../../bench/pilot/rehearse.sh) uses images of a single version. It should start with the last release, change to the new version and go back, all while events flow.
4. **Say which versions work together.** The platform updates the sidecar and each team updates its SDK, so the two differ for a while. Our suggestion: every release works with the one before it, in both directions, and its notes name any exception. Up to alpha.4, every release review [tried this](../evidence/release-review-4.md#compatibility). For alpha.5 there are only [our trials](../evidence/sidecar-upgrades.md#what-we-tried) on simulated Kafka. The [open checks](../project/VERIFICATION.md#round-2-combined-failures) also need to know which directions are supported.

Then run the tests at work [F4 to F6](../operations/WORK-TESTS.md#f-operation) with the steps below. They cover a change, the way back and new credentials.

## Step by step

1. **Check the files.** Run the old and the new image with `-action check` on the old and the new configuration. This needs no network and no Secret. The new pair has to pass. If [another combination fails](../evidence/sidecar-upgrades.md#settings-that-another-version-refuses), image and configuration can only change together.
2. **Put the image and its configuration in one commit.** The template gives every configuration its own name, so each pod gets the pair that was checked, and reverting the commit brings both back. Keep anything that [needs more than a rollout](#what-needs-more-than-a-rollout) out of it.
3. **Run the [preflight Job](../../deployment/confluent/README.md#preflight-rollout-and-rollback)** in a test environment. It finds missing topics and wrong schemas, but not missing permission to read or write.
4. **Start with a service that matters little.** Kubernetes stops by itself when a new pod does not become ready, and with the [readiness check](../operations/OPERATIONS.md#what-readiness-proves) that includes its subscriptions. Look at the first one anyway. Its subscriptions should be `OPEN`, and if events are waiting, the position of the group should move. A pod without a partition proves nothing yet.
5. **Go on, wait or go back.** Go back if the new version is the cause. If Kafka is down or the metrics are missing, wait, because replacing more pods does not help.
6. **To go back, revert the commit.** Argo CD [cannot roll back](https://argo-cd.readthedocs.io/en/stable/user-guide/auto_sync/) an application that it syncs automatically. Then check the version, the subscriptions and the position again. Never reset offsets.

## What needs more than a rollout

| Change | What to do |
| --- | --- |
| A new schema version | Change the application and its sidecar in the same commit, because they compare their schemas. Every reader needs the new version before the first event is written with it, and as long as such events remain, also after going back. |
| The order of a subscription | The SDK may have to come first. See [switching to order per key](../operations/OPERATIONS.md#replay-upgrades-and-rollback). |
| Credentials | Add the new ones, roll out, then remove the old ones. After that, you cannot go back to a version that needs them. |
| How a group shares its partitions | All five alphas do it the same way. A release that changes it needs its own steps, because old and new pods have to agree in between. |
| Another topic, group, `Source` or cluster | This is a [move](../operations/MIGRATIONS.md), not an upgrade. |

Going back does not take back published events or the work of a handler. An older application can also lose something in newer events. In [our test](../evidence/compatibility.md) it read them, but without the currency.

## Not now

| Idea | Why it can wait | Look again if |
| --- | --- | --- |
| Change settings without a restart | Every setting needs its own rules. `PollRecords` and `PageSeconds` mostly change after slow handlers have stopped a subscription, and then the application has to start it again anyway. | a pilot changes settings often |
| Replace only the sidecar | The pauses are longer, and [handlers that publish](../evidence/sidecar-upgrades.md#only-the-sidecar-has-two-more-costs) fail while it stops. | restarting applications hurts in a pilot |
| Two sidecars in one pod | They cannot share an address, each needs its own memory, and open streams still have to end. It also changes the rule of [one sidecar per pod](ARCHITECTURE.md#direction). | measured pauses are worth that |
| A tool that compares two versions before a rollout | `-action check` answers the first question. | many teams have many configurations |
