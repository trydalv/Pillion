# Alerts that fire and stay

1 January 2027 · [Prometheus rules](../../deployment/observability/rules.yaml) · [Loki rules](../../deployment/observability/recovery.loki.yaml)

**Decision.** Two of the three log alerts never worked and are corrected. The alert for a blocked subscription now covers every reason that needs somebody to act, and it stays until the subscription works again.

## Results

**Log alerts.** We loaded the rules into Loki 3.5.0 and sent one line for each of 14 events. An [automatic test](#safety-checks) now repeats this.

| Alert | Before | Now |
| --- | --- | --- |
| `KafkaSidecarRetentionRisk` | Loki refused the rule because of a typing error | Fires for its three events |
| `KafkaSidecarProcessingBlocked` | Refused in the same way | Fires for its six events, including a stopped subscription and refused publishing |
| `KafkaSidecarQuarantined` | Fired for its event | Unchanged |

None of them fired for the other events, such as a normal end or a single failed attempt.

**Metric alerts.** `SidecarSubscriptionBlocked` covered only failed events. A subscription that stopped because of a missing topic, denied access or an event it cannot read raised nothing that lasted. Now all of these set `sidecar_subscription_blocked`. It clears once the subscription has worked for a minute, or when the sidecar restarts.

Publishing that Kafka refuses because of the topic or the permissions has its own result, `refused`. `SidecarRecoveryRequired` fires as long as it goes on, and for up to five minutes after.

## A subscription that does not come back

Added on 2 January 2027. After an upgrade, a pod could [look healthy](sidecar-upgrades.md#a-failed-upgrade-can-look-healthy) although it received nothing. `SidecarSubscriptionNotOpen` now fires when a pod has not had a configured subscription open for two minutes. It stays quiet while `SidecarSubscriptionBlocked` already reports the same subscription on that pod.

We let Prometheus 3.5.0 read five sidecars of alpha.5 every 15 seconds, with the rules as they are, on simulated Kafka. This ran once.

| Worker | `SidecarSubscriptionNotOpen` |
| --- | --- |
| Its subscription had stopped, and then only the sidecar was replaced | Fired 3 minutes after the change, when the signal for a blocked subscription was gone |
| The sidecar refused the subscription because of another catalog name | Fired after 2.5 minutes, and cleared within a minute after the repair |
| The application never opened the subscription | Fired after 2.5 minutes |
| A subscription that works | Quiet |
| No subscription in the configuration | Quiet |

The alert is a warning. The [readiness check](worker-readiness.md) notices the same problem within seconds and stops a rollout. The alert is there for what happens later, and for pods without that check.

We did not raise `sidecar_subscription_blocked` from a new sidecar instead. That signal only clears after events were processed, so an application that starts slowly on a quiet topic would keep a false alarm.

## Safety checks

- The [rule tests](../../deployment/observability/test.yaml) now cover all five Prometheus alerts. Three of them also have to clear again. We broke the rule for a subscription that is not open in six ways, and the tests noticed each. They run on every code change.
- A [Loki test](../../deployment/observability/loki.ps1) loads the log alerts into a real Loki on every code change. It sends one line for each event that the sidecar can log and compares which alerts fire. A new event in the code fails the test until somebody decides whether it needs an alert.
- `TestMissingTopic` checks the signal and the count. We removed each of them on purpose, and the test noticed.

## Limits

- A subscription that is refused because of [different schemas](../../sdk/README.md#when-a-subscription-cannot-run) or an unknown name is in the log and in the application's error, but does not set `sidecar_subscription_blocked`. `SidecarSubscriptionNotOpen` covers it.
- A subscription that is open but cannot reach Kafka raises neither of the two.
- `SidecarSubscriptionNotOpen` needs about three minutes. It does not stop a rollout. The [readiness check](worker-readiness.md) does.
- It also fires for a pod that never opens a subscription in its configuration, such as the [publisher of the test application](../operations/WORK-TESTS.md#f-operation).
- The log alerts look back five minutes. Use the metric for a problem that lasts.
