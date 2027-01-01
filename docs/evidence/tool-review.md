# Build and test tool review

30 December 2026 · [Policy](../project/DEPENDENCIES.md) · [First release review](release-review.md) · [Vulnerability scans](vulnerability-scans.md)

These tools build, test or measure Pillion. None is part of the image or the SDK. They matter because a bad build tool could change what is shipped, and because developers run them on their own computers.

## Tools that can affect what is shipped

| Tool | Pinned by | Notes |
| --- | --- | --- |
| Go builder and Gradle images | Digest | Also used for the release |
| Kotlin and Protobuf Gradle plugins, `protoc` and its Java and Kotlin plugins | Version and checksum | One [accepted finding](vulnerability-scans.md#accepted-findings) |
| Go code generators for the contract | Version, and `protoc` by the Debian release in the pinned image | The generated code is committed. The contract check now fails if it differs from freshly generated code. |
| `actions/checkout`, `actions/upload-artifact` | Commit, since this review | Published by GitHub. Checkouts no longer leave a token behind. |
| GitHub's Linux runner with Docker, PowerShell and the GitHub CLI | Not pinned | GitHub updates it. The [rebuild checks](reproducible-builds.md) would show a changed result. |

## Tools for tests and benchmarks

| Tool | Result |
| --- | --- |
| Kafka simulator, `kfake` | No findings. It has no tagged releases, so an exact revision is used. |
| Sample application | No findings |
| Contract test for the JVM | 7 findings, now none |
| Benchmarks | 57 findings, now none |
| Kafka and Schema Registry 7.8.0, Prometheus and Buf images | Pinned by digest, not scanned. They run in disposable test networks or offline. |
| Loki 3.5.0 image, added on 1 January 2027 | Pinned by digest, not scanned. [Review](#loki) |
| kind 0.33.0, added on 1 January 2027 | Pinned by version. Its Kubernetes image is pinned by digest inside kind, and was not scanned. [Review](#kind) |

**Exposure was low.** The benchmarks talk only to a local test broker, and nobody downloads them.

## Updates

| Component | From | To | Used in |
| --- | --- | --- | --- |
| Kafka Java client | 3.9.1 | 4.3.2 | Benchmarks and the compatibility test |
| gRPC Java | 1.71.0 | 1.86.0 | Benchmarks |
| Avro | 1.12.0 | 1.12.2 | Benchmarks |
| Protobuf Java | 3.25.6 | 3.25.9 | Benchmarks |
| Jackson Databind | 2.18.3 | 2.22.4 | Benchmarks and contract test |
| gRPC Go | 1.71.0 | 1.85.0 | Benchmarks |
| Protobuf Go | 1.36.6 | 1.36.12 | Benchmarks |
| franz-go | 1.18.1 | 1.22.5 | Benchmarks, same as the engine |
| Confluent's Go client | 2.8.0 | 2.16.1 | Benchmarks |

**Review record for Kafka Java client 4.** Same project, license and purpose. A new major version was needed because the fixes are not in 3.9. Version 4.3.2 was chosen over 4.4.0, which brings an older Snappy library with known vulnerabilities. It stays out of the SDK and the image. Roll back by restoring the version.

**Older benchmark results used the older clients.** Do not compare them directly with new runs. Repeat both sides instead.

## Verification

- `sdk/test.ps1` passes. It includes the compatibility, transaction and partition comparisons with the updated Java client.
- `bench/perf/test.ps1` builds, runs and audits every event for the SDK and the native client.
- The first benchmark project builds, and its Go tests pass. It was not run against Kafka.
- Regenerating the Go contract code gives exactly the committed files.
- A full scan of the resolved libraries has no findings.

## Remaining

- These libraries are not part of the weekly scan. Repeat this review before a stable release.
- Kotlin 2.4.20 fixes the accepted plugin finding. It also raises the Kotlin version for SDK users, so it needs its own change.

## Loki

The maintainer approved this test tool on 1 January 2027.

- **Identity.** The official image `grafana/loki:3.5.0` from Grafana Labs, pinned by digest.
- **Need.** Two of the three log alerts contained a typing error that only Loki itself reported.
- **License.** AGPL 3.0. The test runs the unmodified image and ships nothing from it.
- **Exposure.** It listens on the local machine only, gets made-up log lines and no credentials, and is removed after the test. Its usage reports to Grafana are turned off.
- **If it goes away.** Remove the test. The alerts and Pillion do not depend on it.

## kind

The maintainer approved this test tool on 1 January 2027.

- **Identity.** `sigs.k8s.io/kind` 0.33.0, from the Kubernetes project. It starts a small Kubernetes cluster in a Docker container.
- **Need.** Pillion is meant to run next to an application in a pod. Nothing tested that automatically, and the [first run](kubernetes.md) found mistakes that Docker alone did not show.
- **Integrity.** Go builds it from source and compares that with its public checksum database.
- **License.** Apache 2.0. Nothing from it is shipped.
- **Exposure.** Its container has full rights on the machine that runs it, as Kubernetes needs. In the automatic checks, that machine is thrown away afterwards. The `kubernetes` job gets no credentials and uploads nothing, so it cannot change what is shipped. The cluster contains made-up events only.
- **If it goes away.** Any other local cluster can run the same files.
