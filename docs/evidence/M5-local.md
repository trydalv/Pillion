# M5 local template evidence

The [Confluent Cloud template](../../deployment/confluent/README.md) builds on the uncommitted M3 and M4 work in the project checkout. No work account, live credentials, cluster or external registry was used for these checks.

## What passed

- From `engine/` on Windows with `GOPROXY=off`, `go test -count=1 config.go config_template_test.go`, `go test -count=1 ./internal/...` and `go vet ./internal/...` passed. These cover both configuration files, mounted test credentials, authenticated lookups against a local HTTPS stub, TLS trust rejection, HTTP 401 and redirect handling, unexpected schema type, ID, version, subject, digest, references and response size.
- `.\deployment\confluent\check.ps1` built `kafka-sidecar:m5-local` using Go 1.24 and a non-root scratch runtime. Docker vet and race tests passed for the engine, registry helper and delivery state. The engine rejected cross-topic writer use and the loopback health probe succeeded. The compiled image returned `configuration valid` and `M5_TEMPLATE_OK` with networking disabled and a read-only filesystem.
- The image build skipped the broker integration test and the external template file test. The template was checked separately by the compiled image. After the run, the JSON was moved unchanged into `config/` so the worker and preflight Kustomizations could share it. The local file test passed again at the final path. The updated Docker wrapper was syntax-checked. The M3 and M4 Kafka runs predate the transport changes.
- `kubectl kustomize deployment/confluent` and `kubectl kustomize deployment/confluent/preflight` rendered with kubectl 1.36.1 and Kustomize 5.8.1. Both resolved the same hashed ConfigMap, sidecar image, mount paths and Secret names. The worker rendered only a ConfigMap and zero-replica Deployment. Preflight rendered only a ConfigMap and Job. Rendering does not verify admission policies or connectivity.

## Work environment gates

1. Confirm authentication, trust, networking, topic and group names, existing Secret keys and the organization's JVM event format. Review changes with the platform owner.
2. Supply approved schema versions and exact schema digests. Include every retained writer needed for replay. Test compatibility with the packaged reader catalog. Schema references and legacy records without the expected identity headers remain unsupported.
3. Run the opt-in preflight with the target namespace's identities. Validate topic permissions, unauthorized access, credential replacement and rollback on an approved canary. Confirm that readiness and shutdown match the application.
4. Record performance, group changes, surge and quotas in the target environment. M5 remains open until these checks are evidenced. Local work on M6 can proceed independently.
