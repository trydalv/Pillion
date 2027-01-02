# Confluent Cloud wiring template

Use this directory as a starting point in your platform Git repository. The [worker](worker.yaml) has zero replicas, invalid example image names and no exposed ports. The [Argo CD example](application.example.yaml) is outside the Kustomization resource list. No Secret, Kafka topic, ACL, schema, KEDA scaler or cluster role is created. The shared Helm adapter remains a follow-up.

## Local checks

From the repository root on Windows with Docker Desktop running Linux containers, run

```powershell
.\deployment\confluent\check.ps1
kubectl kustomize deployment/confluent/preflight
kubectl kustomize deployment/confluent
```

The script builds `pillion:m5-local`, runs Go vet and race tests, and loads the template in a read-only, network-disabled container. It requires no work credentials. The render commands print manifests locally. No step applies Kubernetes objects or pushes an image. A successful config check verifies structure only. The sample's all-zero fingerprints and reserved endpoints cannot establish a working connection.

## Replace at work

| File | Inputs |
| --- | --- |
| [sidecar.json](config/sidecar.json) | Kafka bootstrap host and port, HTTPS registry origin, catalog, producer source, logical bindings, existing topics, group, ordering and approved writer pins |
| [worker.yaml](worker.yaml) | Deployment and selector names, application and sidecar image digests, Secret names and key mappings, application settings, resource budgets and rollout policy |
| [preflight/job.yaml](preflight/job.yaml) | Same sidecar digest and Secret mappings as the worker. Use a new job name for each preflight run |
| [application.example.yaml](application.example.yaml) | Argo CD project, repository, revision, environment path, destination cluster and existing namespace |

The template stops on missing committed offsets, including a new group. Review [bootstrap and retention](../../docs/operations/RECOVERY.md) before starting the first consumer. The one-hour warning is an example. Keep `Mode` set to `confluent` and keep `-require-cloud` on the container. The development configuration explicitly selects `local` and uses no credentials. The application and sidecar share IPv4 loopback at port 7000. The example application environment variables are inputs for your application to read and pass to the SDK. The SDK does not read them automatically. The example expects a non-root application image, a cluster supporting native sidecars and outbound DNS and TLS connectivity to every advertised broker and the registry.

The platform supplies two existing Kubernetes Secrets. Change the `key` fields in both manifests if your Secret keys have different names. Keep the file paths fixed.

| Existing Secret | Keys | Sidecar mount | Use |
| --- | --- | --- | --- |
| `replace-kafka-api-v1` | `api-key`, `api-secret` | `/var/run/sidecar/kafka/{key,secret}` | SASL/PLAIN over verified TLS for producer and consumers |
| `replace-registry-api-v1` | `api-key`, `api-secret` | `/var/run/sidecar/registry/{key,secret}` | HTTP Basic authentication over verified HTTPS |

The image contains the build image's public CA bundle. TLS 1.2 is the minimum. Confirm the credential mechanism and certificate trust chain before rollout. OAuth and private CA configuration are outside this template. Do not put credentials in the JSON, application environment, image, Git, command line or build context. Restrict changes to endpoints and mounted Secrets to trusted platform maintainers.

## Pin the Avro contracts

Ship the application, its schema bundle and the sidecar configuration as a matched release. Confluent mode requires the [pinned catalog ID](../../docs/design/PROTOCOL.md#catalog-id-for-a-pinned-topic) on every stream. Set `Catalog` to the logical name only. The sidecar and Kotlin SDK append the digest independently. The application needs all writer versions configured on its topic, even when it publishes only the newest version. Use separate codecs when topics have different writer sets. Keep the previous matched release for rollback and confirm it can read all retained versions before reverting.

For each permitted topic and writer reference, choose an explicit subject and positive version. Include older versions still present in retained records. Package those same schemas with the SDK. Use the exact string returned in the approved registry response's `schema` property, after JSON decoding. Compute SHA-256 over those UTF-8 bytes with no extra formatting, newline or byte-order mark. This is a byte-level check. Equivalent JSON with different whitespace produces a different digest.

For example, with an approved, non-secret subject-version response saved locally outside Git, this PowerShell snippet prints the digest.

```powershell
$response = Get-Content -Raw -Encoding UTF8 -LiteralPath .\approved-subject-version.json | ConvertFrom-Json
$bytes = [Text.Encoding]::UTF8.GetBytes([string]$response.schema)
$sha = [Security.Cryptography.SHA256]::Create()
try { ([BitConverter]::ToString($sha.ComputeHash($bytes))).Replace('-', '').ToLowerInvariant() }
finally { $sha.Dispose() }
```

At startup the sidecar issues read-only requests to `/subjects/{subject}/versions/{version}`. It verifies the subject, version, type, positive ID and digest. The cache is limited to 128 pins and 1 MiB per response. Timeouts are five seconds per lookup and 30 seconds for the catalog. Registry redirects, external schema references, ambiguous IDs within one topic and unknown writer mappings fail closed. Warm processes use the resolved IDs without per-event registry requests. A cold process requires all lookups to succeed. Choose a new catalog name and coordinate both application and sidecar when changing the mapping.

Confirm raw key bytes, Avro payload-prefix framing, and tombstones with a real JVM fixture. Events without the `sidecar.` headers get [an identity from their place in Kafka](../../docs/evidence/foreign-events.md). A verified pin establishes the configured schema mapping. The sidecar does not decode every Avro datum or implement registry rules. Keep the M2 interoperability gate open until these conventions are verified.

## Preflight, rollout and rollback

1. Build the [runtime image](Dockerfile) from the repository root in your approved CI. Publish it to your registry, record its digest and pin both manifests. Review the ConfigMap and Secret references together in the target environment.
2. Render the preflight directory separately. It includes the same generated ConfigMap and an opt-in Job. Run only in an approved non-production namespace using your usual deployment workflow. The Job reads the pinned schemas, signs in to Kafka and lists every configured topic that is missing or hidden from this account. It does not publish, join a group or commit offsets. It cannot tell whether the account may read, write or use the group.
3. Confirm the exact topic, consumer group and schema access in a controlled canary using synthetic records. Start with one replica, then test ordering, replay, invalid credentials, revoked permissions, registry downtime and resource usage. Keep the Argo CD application pointed at the worker environment path. Do not enable recursive directory deployment of these examples.
4. The native sidecar starts before the application. Its startup probe only asks whether it answers. Its readiness probe passes once the application has [every configured subscription open](../../docs/operations/OPERATIONS.md#what-readiness-proves), so a version that cannot do that does not replace the old pods. This check needs a sidecar of version 0.1.0-alpha.6 or later. With an older one, use `-action=probe` for both. A registry failure at cold start can prevent startup. Broker outages after startup do not fail either probe. The application should drain its SDK streams before exiting.
5. For rotation, prepare a second set of valid credentials in versioned Secrets, preflight the new references, then roll the pod template. Secrets are read at startup. Confirm all old pods have exited before revoking previous credentials. To roll back, restore the compatible application, image, catalog and still-valid Secret references together. Preserve the group ID unless a replay is intentional.

The resources are placeholders. Account for rolling surge, replica count, one producer per worker, one consumer per active subscription and cluster quotas. Qualify the [scaling plan](../../docs/design/SCALING.md) separately before enabling KEDA.

## References

[Confluent Kafka clients](https://docs.confluent.io/cloud/current/client-apps/client-faq.html) · [Registry access](https://docs.confluent.io/cloud/current/sr/schemas-governance-security.html) · [Registry API](https://docs.confluent.io/cloud/current/sr/sr-rest-apis.html)
