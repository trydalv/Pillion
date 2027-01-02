# Operating the sidecar

Both example configurations serve metrics at `http://127.0.0.1:9464/metrics`. Omit `MetricsListen` to turn them off. That address can be reached only inside the pod. There are two ways to collect them:

- **From outside the pod.** Set `MetricsListen` to `0.0.0.0:9464`, so that a central Prometheus can read the metrics directly. This is the easier way.
- **With a collector in the pod.** Keep the address. Do not use host networking, and do not mount Kafka or Schema Registry credentials in the collector.

Messaging itself always stays inside the pod.

## Read metrics from outside the pod

1. Set `"MetricsListen":"0.0.0.0:9464"` in the sidecar JSON.
2. Add the port to the `pillion` container, so that others can find it: `ports: [{name: metrics, containerPort: 9464}]`.
3. The port has no sign-in. Allow only your Prometheus with a network policy. The metrics contain the names of your subscriptions and destinations, but no topics, keys or payloads.
4. Give every series the labels `namespace`, `workload` and `pod` and the job name `pillion`. The alerts and the dashboard use them.

For traces, set `"OTLP":"collector.example:4317","TraceSample":0.01`. A collector outside the pod is always reached with TLS. If its certificate comes from a private authority, mount that certificate and name the file in `OTLPCAFile`. The sidecar sends no password.

This has been [tested between containers](../../docs/evidence/metrics-outside.md), but not on a cluster yet.

## Wire up a pilot

1. With a collector in the pod, merge the scrape job below into the collector's Prometheus receiver. Supply namespace, workload and pod labels at collection time, using the downward API or your platform's resource mapping. Keep `job=pillion` and a distinct series per pod. Verify labels in the destination before importing the [Grafana dashboard](dashboard.json).
2. For traces, add `"OTLP":"127.0.0.1:4317","TraceSample":0.01` to the sidecar JSON and enable an OTLP gRPC receiver there. Omit both to disable. The local hop is plaintext. Configure authenticated export to your backend in the collector. No exporter or collector is needed for normal delivery.
3. Test [Prometheus rules](rules.yaml) from this directory with `promtool test rules test.yaml`. Set contact points and tune windows before enabling notifications. Page on `SidecarSubscriptionBlocked`. It means that a subscription has stopped or waits until somebody acts. `SidecarSubscriptionNotOpen` is a warning. It means that a pod has not had its subscription open for two minutes, for example [long after a rollout](../../docs/evidence/alerts.md#a-subscription-that-does-not-come-back). During a rollout the [readiness check](../../docs/operations/OPERATIONS.md#what-readiness-proves) is faster. If you do not use that check, page on this one too. It also fires for a pod that never opens a subscription in its configuration, so leave out what a worker does not use. If your application needs longer than two minutes to start, raise `for`. The [Loki rules](recovery.loki.yaml) cover log events even when no metric baseline exists, and `loki.ps1` tests them in a real Loki. Deduplicate overlapping notifications.
4. Exercise a failing handler, a missing offset and collector loss using synthetic traffic. Verify incident routing, recovery and the [operator procedure](../../docs/operations/RECOVERY.md). Check deployment availability independently. A missing collector cannot report its own scrape failures.

```yaml
scrape_configs:
  - job_name: pillion
    scrape_interval: 15s
    scrape_timeout: 5s
    static_configs:
      - targets: ["127.0.0.1:9464"]
        labels:
          namespace: replace-namespace
          workload: replace-worker
          pod: replace-with-unique-pod-name
```

## Interpret the data

| Signal | Meaning and response |
| --- | --- |
| `sidecar_events_total` | Publish, delivery and handler counts are records or attempts. Commit counts are calls. The handler result `returned` counts events given back during shutdown before any handler saw them. It is not an error. `timeout` counts events that no handler finished in time. Each receipt counts once under `operation="publish"` as `published`, `rejected` or `unknown`. Topic, authorization and authentication errors additionally increment `operation="publish_problem",result="refused"`. Update queries using the old publish/refused pair. Do not add this diagnostic to receipt totals. The dashboard filters on publish. The refusal alert still matches by result. A confirmed publish may still lose its gRPC receipt. Reconcile unknown outcomes by stable identity. |
| `sidecar_build_info` | Always 1. The label `version` says which sidecar runs, so `count by (version) (sidecar_build_info)` shows how far an update has come. The log line `serving` has it too. An image you build yourself says `dev`, unless you pass `--build-arg VERSION=…`. |
| `sidecar_streams`, `sidecar_inflight_records` | Open streams and records awaiting handler replies. This includes up to 64 records per stream that wait in the application for a free handler. For a subscription that is not open, `sidecar_streams` with the direction `subscribe` is 0 from the start of the sidecar. A zero-credit stream can be open without joining Kafka. Check application capacity, restarts and group lag when progress stops. |
| `sidecar_subscription_blocked` | 1 once an event has failed for the last time, or the subscription has stopped for another reason that needs somebody to act. The log line `subscription_stopped` names it. It is also 1 when the application has not come back 30 seconds after an interruption, which the log calls `subscription_missing`. It clears after a completed page commits since the last block and the stream has been open for a minute after the topic check, with credit, no current page and no known outage. Restart also resets the gauge. A healthy idle or unassigned worker can retain a previous block. Check assignment, group offsets and lag before intervening. Progress on another pod is invisible here. SDK OPEN indicates a handshake, while the native pilot checks assignment. Neither proves group recovery. Follow the [blocked event steps](../../docs/operations/OPERATIONS.md#diagnostics-and-response). |
| `sidecar_operation_seconds` | Publish batch through Kafka callback, gRPC delivery send or Kafka commit. Measure business processing separately. |
| `sidecar_oldest_fetch_age_seconds` | Oldest timestamp in each decoded page. Clock skew, idle periods and stalled fetching affect it. Use broker group lag and retention monitoring independently. |
| Failed attempts | Each one is a log line, `event=handler_failed`, with partition, offset, attempt and type of the exception, or `TIMEOUT`. In an outage every event fails, so a subscription writes at most 30 of these lines in ten seconds, and then one line `handler_failed_more`. `sidecar_events_total` counts all of them under operation `handler`. |
| Recovery and quarantine | Check JSON log messages for partition, offset and failure class. Stop replay on ambiguous writes. Deduplicate copies by subscription, group, topic, partition and offset before authorization. |

Spans use batch-level sampling and link valid `traceparent` headers already present on records. They do not synthesize or propagate missing headers. The bounded exporter drops spans on overload. Do not infer event counts from traces. Test telemetry overhead at pilot load. Application logs and deployment labels must separately follow the organization's privacy rules.
