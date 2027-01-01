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

## Safety checks

- The [rule tests](../../deployment/observability/test.yaml) now cover all four Prometheus alerts. Two of them also have to clear again. They run on every code change.
- A [Loki test](../../deployment/observability/loki.ps1) loads the log alerts into a real Loki on every code change. It sends one line for each event that the sidecar can log and compares which alerts fire. A new event in the code fails the test until somebody decides whether it needs an alert.
- `TestMissingTopic` checks the signal and the count. We removed each of them on purpose, and the test noticed.

## Limits

- A subscription that is refused because of [different schemas](../../sdk/README.md#when-a-subscription-cannot-run) or an unknown name is in the log and in the application's error, but does not set the metric.
- The log alerts look back five minutes. Use the metric for a problem that lasts.
