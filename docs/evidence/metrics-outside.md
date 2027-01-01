# Metrics and traces outside the pod

1 January 2027 · [Setup](../../deployment/observability/README.md) · [Tests](../../engine/telemetry_test.go)

**Decision.** A Prometheus server may read the metrics directly from the pod, and traces may go to a collector elsewhere. Both are off until you configure them. Messaging stays inside the pod.

## What changes

| Setting | Before | Now |
| --- | --- | --- |
| `Listen` (messaging) | Only inside the pod | Only inside the pod |
| `MetricsListen` | Only inside the pod | Any IP address, such as `0.0.0.0:9464` |
| `OTLP` (traces) | Only inside the pod | Also a host outside it, always encrypted with TLS |
| `OTLPCAFile` | — | A file with the certificate authority of the collector, if it is a private one |

## Checked

- Prometheus 3.5.0 in one container read the metrics of a sidecar in another. A sidecar with the old address could not be read, and the messaging port refused the connection.
- The metrics port answers only `/metrics`. Topic names do not appear in it.
- Traces reach a collector whose certificate is trusted. With any other certificate, nothing arrives.
- Wrong settings stop the start with a message that names the setting.

The first check was done by hand. The others run on every code change.

## Review record

This widens the approved scope of two components. The maintainer approved it on 1 January 2027, as the [dependency policy](../project/DEPENDENCIES.md#review-record) requires.

- **Need.** Dashboards and alerts belong in the organization's own systems. A collector in every pod is extra work and memory.
- **Component.** The approved Prometheus and OpenTelemetry modules in the same versions, and TLS from Go's standard library. No new module.
- **Where the data goes.** Metrics go to whoever can reach the port. Traces go to the one configured host.
- **What it contains.** Names of subscriptions and destinations from the configuration, counts and times. No payloads, keys, event IDs, topic names or credentials.
- **Permissions.** No sign-in on the metrics port. Limit access with a network policy. The connection for traces has no sign-in either, only TLS.
- **During an outage of the collector.** Up to 512 spans wait in memory and more are dropped. Messaging continues.
- **Rollback.** Set `MetricsListen` back to `127.0.0.1:9464` and remove `OTLP`, `OTLPCAFile` and `TraceSample`. An older sidecar does not start with the new values, so change them first.

## Limits

- Not tried on a Kubernetes cluster yet.
- The encrypted traces were tested with a small receiver of our own, not with a real collector.
- A collector that wants a password or a client certificate needs a collector in the pod in between.
