# Dependency policy

Effective 29 December 2026 · Owner — Pillion platform maintainers · Applies to contributors, agents and automated updates

Use established libraries for complex work such as Kafka, Avro and tracing. Prefer the standard library or an existing dependency when it meets the need cleanly. A small independent project can qualify on the same evidence as a foundation project. We set no minimum star count, maintainer count or release frequency.

**Approval covers an exact component, its purpose and where it runs.** A trusted publisher, a familiar name or approval in another project helps establish provenance. None grants blanket approval to a namespace, fork, plugin, exporter or new permission. This is a repository policy. Follow any stricter organizational rules when deploying at work.

## How to make a decision

| Change | Required action |
| --- | --- |
| Standard library, repository code or an approved dependency used within its existing scope | Use normal code review. No separate dependency request. |
| Routine version update with the same upstream, behavior and scope | Review release notes and resolved dependency changes. Run affected checks. No repeat admission review. |
| New direct runtime dependency, including direct use of a transitive package, new major version, new upstream or expansion of runtime scope | Include the [review record](#review-record) in the same pull request. A platform maintainer reviews it before merge. Update the register for ongoing runtime use. |
| New native code, privileged build step, credential access, network destination, telemetry export, public SDK type or change to delivery semantics | Include the review record even for an approved component. Obtain explicit review from the maintainer responsible for the affected boundary. Explain containment, failure behavior and rollback. |
| Unclear origin, integrity, maintenance, licensing or unexplained behavior | Hold adoption until the concern is resolved. Apply the [stop conditions](#stop-conditions) below. |

Use the stricter row when several apply. Approval happens through review of the change. Contributors can propose a library without a separate advance approval process. Agents must flag new dependencies and cannot approve their own additions or exceptions.

## Approved runtime dependencies

The following direct dependencies are accepted for their listed roles. Version selection stays in the linked manifests. Approval of a project does not certify the safety of a particular release. Review upgrades and inherited dependencies separately.

### Go sidecar and contract

[Engine manifest](../../engine/go.mod) · [Contract manifest](../../contract/go/go.mod)

| Module | Approved use |
| --- | --- |
| `github.com/twmb/franz-go` | Kafka producer, consumer, errors and SASL in the engine. Retain one production Kafka client. |
| `github.com/twmb/franz-go/pkg/kmsg` | Kafka integration only, for group offset responses and related checks. Keep protocol structures out of the scheduler and public API. |
| `google.golang.org/grpc`, `google.golang.org/protobuf` | Generated contract, transport, message handling, local health and telemetry transport. Plaintext connections stay on loopback outside isolated tests. |
| `github.com/prometheus/client_golang` | Metrics registry, collectors and scrape handler, inside the pod or on its network. |
| `go.opentelemetry.io/otel`, `go.opentelemetry.io/otel/trace`, `go.opentelemetry.io/otel/sdk`, `go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc` | Trace context, bounded sampling and optional export to the configured collector, with TLS if it is outside the pod. |

Keep [delivery state](../../engine/internal/delivery/) independent of Kafka, gRPC and observability libraries. Preserve the pure Go release build with `CGO_ENABLED=0`. Keep telemetry free of credentials, payloads, customer keys and event IDs. Grafana consumes the [dashboard](../../deployment/observability/dashboard.json). Adding a Grafana client or plugin requires its own review.

### Kotlin SDK

[SDK manifest](../../sdk/kotlin/build.gradle.kts) · [Public types](../../sdk/kotlin/src/main/kotlin/pillion/Types.kt)

| Artifact | Approved use |
| --- | --- |
| `org.jetbrains.kotlin:kotlin-stdlib`, `org.jetbrains.kotlinx:kotlinx-coroutines-core` | Kotlin runtime, suspending APIs, flows and cancellation. |
| `org.apache.avro:avro` | Avro codecs and the schema and record types already exposed by the SDK. |
| `com.fasterxml.jackson.core:jackson-databind` | Version floor for the copy Avro uses to parse schemas. Do not import it. Remove it once Avro asks for a fixed version. |
| `io.grpc:grpc-kotlin-stub`, `io.grpc:grpc-stub`, `io.grpc:grpc-protobuf`, `io.grpc:grpc-netty-shaded`, `com.google.protobuf:protobuf-kotlin` | Generated bindings and transport implementation. Keep transport types out of the developer-facing messaging API. |

Use implementation scope unless a type must cross the SDK boundary. Check the published Maven metadata and run a separate consuming application. Keep broker clients, registry credentials, logging backends, Spring and Kubernetes libraries out of the core SDK.

## Tools, tests and indirect dependencies

- Existing use of `github.com/twmb/franz-go/pkg/kfake` stays in the [simulator](../../engine/simulator/go.mod). The direct `go.opentelemetry.io/proto/otlp` import is for the test receiver. The exporter may also bring it in transitively.
- Keep `github.com/confluentinc/confluent-kafka-go/v2` and `org.apache.kafka:kafka-clients` in benchmarks. The JVM probe, sample, test runners, generators and historical Kotlin server grant no production approval.
- For a new isolated test helper, record its coordinate, source, license, purpose and isolation in the PR. A normal reviewer may accept it. For new plugins, generators, actions, images and other tools that execute privileged code, handle credentials or produce shipped artifacts, require the full review record and platform maintainer approval.
- Review changes to the resolved graph with the parent dependency. Investigate unexpected publishers, native binaries, new build hooks, licenses and large dependency increases. Ordinary indirect libraries do not need individual register entries. Promotion to direct use requires review even if the manifest already names the module.

## Review record

Keep this short and link evidence. The [pull request template](../../.github/pull_request_template.md) provides the prompts.

1. **Identity and need.** Give the exact module or coordinate, version, canonical upstream, owner and scope. Explain the benefit over existing options.
2. **Trust and maintenance.** Match the published artifact to upstream instructions. Check ownership history, release provenance, source and tests, support or security response, applicable license and known advisories. A stable, quiet library can qualify. Explain who could maintain or replace it if upstream stops.
3. **Impact.** Summarize direct and transitive changes, SDK compatibility, permissions, network access, background tasks, sensitive data and failure modes. Identify the rollback path.
4. **Evidence.** Run relevant build, compatibility and failure tests. For hot paths, compare throughput, p99 and allocations or memory under equivalent load. For Kafka behavior, include ordering, redelivery and commit safety. Label missing evidence explicitly.

For example, adding another metric with the existing Prometheus registry needs normal review. A new OpenTelemetry exporter needs explicit review of where data goes and what happens during an outage. A small independent Avro helper can qualify with verifiable origin, clear licensing, useful tests and demonstrated value.

## Automated checks

The [workflow](../../.github/workflows/sidecar.yaml) runs the repository's [standard-library checker](../../tools/dependencies/) against [approved coordinates and majors](../../tools/dependencies/policy.json). The [Go inventory](../../tools/dependencies/go.txt) and [SDK inventory](../../tools/dependencies/sdk.txt) make version changes visible in review. CI compares both to fresh output.

| Check | What it covers |
| --- | --- |
| Go | Linux amd64 and arm64 with cgo disabled, which must use the same modules. All non-test packages in the engine and contract modules. Direct imports are mapped to their resolved modules. The scheduler must remain free of external dependencies even through local wrappers. Only the local contract replacement is allowed. |
| Kotlin SDK | The exported Gradle API and runtime variants and their corresponding Maven scopes must agree. Coroutines' JVM artifact is mapped to its multiplatform coordinate. Transport dependencies cannot become API dependencies without review. |
| Go vulnerability scan | The pinned Go scanner checks the engine and contract independently. A symbol finding or a scanner error fails the job. Review applicability before deciding release impact. A policy exception cannot suppress the scan. |
| All known vulnerabilities | [osv-scanner](../evidence/vulnerability-scans.md) checks every Go module, SDK library and SDK build plugin by version. A [weekly run](../../.github/workflows/scan.yaml) adds the latest released image. Accepted findings need a reason, an end date and maintainer review in [one file](../../tools/dependencies/osv-scanner.toml). |

From the project root with Go 1.27.5, run the following in PowerShell. The SDK check requires the Maven export from a successful `.\sdk\test.ps1` run.

```powershell
go -C tools/dependencies test ./...
go -C tools/dependencies run . -check
$sdk = Get-ChildItem sdk/build/maven/io/github/trydalv/pillion-kotlin/*/*.module
go -C tools/dependencies run . -check -sdk $sdk.FullName
```

Review any inventory change. Omit `-check` to print the sorted report without writing it. For an ordinary upgrade, update only the affected inventory after confirming the new graph. For a new direct dependency, changed scope or major version, propose the corresponding register changes here and in `policy.json` with the review record. Keep one release candidate in the local SDK export directory. Generate inventories from a successful command only, in UTF-8 with LF endings. Windows PowerShell 5.1 redirects output to UTF-16 by default.

Changes to the checker, workflow, policy or inventories require human review. Automation cannot authenticate an approver, evaluate licenses, determine what data a package exports, or identify every use of a newly imported package inside an existing module. SDK checks cover published direct metadata. They do not inspect shaded bytecode, build plugins or the full classpath of downstream applications.

## Kotlin build locks

The SDK build accepts only recorded versions and files. This covers its libraries, Gradle plugins and code generators.

| File in `sdk/kotlin` | Records |
| --- | --- |
| `gradle.lockfile`, `buildscript-gradle.lockfile` | The exact version of every direct and indirect library and build plugin |
| `gradle/verification-metadata.xml` | The SHA-256 checksum of every downloaded file |

A higher version or a changed file stops the build. After an intended update, run this from the repository root. It starts with an empty Gradle cache so that no file is missed.

```bash
image=$(awk '$2 ~ /^gradle:/ { print $2; exit }' sdk/Dockerfile)
docker run --rm -v "$PWD:/src" -w /src/sdk/kotlin -e GRADLE_USER_HOME=/tmp/fresh "$image" \
  gradle --no-daemon --write-locks --write-verification-metadata sha256 dependencies test sourcesJar javadocJar
```

- Review the diff as carefully as the update itself. Remove the entries of versions that are gone.
- The command records the code generators for Linux only. When `protoc` or `protoc-gen-grpc-java` changes, add the checksums for Windows, macOS and Linux on ARM by hand. Local builds on those systems need them.
- If verification fails without an update, treat it as a [stop condition](#stop-conditions). Do not regenerate the file to make it pass.

Container images are pinned by digest in every Dockerfile, Compose file and workflow. Update the tag and digest together. GitHub actions are pinned by commit, with the version in a comment. The sample, benchmark and compatibility projects have fixed direct versions but no lock files, because they are not shipped.

## Stop conditions

Do not introduce a lookalike package, unexplained fork, unverifiable binary, mismatched checksum, concealed download or unexpected data export. Stop if an artifact unexpectedly changes owner or contents until independently verified. Do not bypass verification to make a build pass. Unresolved origin, integrity, license suitability or unauthorized data access blocks adoption.

Prefer supported, immutable releases. Exclude floating versions, mutable snapshots, arbitrary local replacements and ad hoc download scripts from releases. An abandoned package, prerelease, untagged production revision or unsupported toolchain needs a supported alternative or a time-limited exception. Investigate advisory findings for actual exposure. Block release on an applicable critical or high-severity issue without a fix or approved mitigation.

For an exception, record the exact component and version, scope, risk, compensating control, responsible owner, approving maintainer, expiry date and removal issue in the PR and link it here. Exceptions cannot waive unresolved origin, integrity, license suitability, unauthorized access or organizational requirements. Reassess before expiry. An expired exception blocks further release of the affected component.

For a temporary coordinate or version exception, add an entry to the `exceptions` array in `policy.json`. Required keys are `scope` (engine, contract, sdkApi or sdkRuntime), `component`, `version`, `risk`, `control`, `owner`, `approver`, `review`, `issue` and `expires`. Use exact versions and a YYYY-MM-DD expiry. The entry becomes invalid at the start of that date in UTC. Incomplete and expired entries fail validation even if unused. No exceptions are currently granted.

## Maintenance and release checks

- Keep Go module manifests and checksums under review. The repository-local contract replacement in the engine is first-party source built from the same revision. The simulator's pinned test revision and the sample's local Maven snapshot are development-only.
- For a release, use supported toolchains, immutable artifact references and trusted repositories. Record resolved versions and verify artifact integrity. Review changes to Gradle locks and verification metadata when introduced. Keep package, plugin and generator updates visible in the diff.
- Before a release, the platform maintainer records Go vulnerability analysis, JVM and image scan results, license review and a component inventory for the image and SDK. Reassess affected versions on security notices or ownership changes. Document remediation or an approved exception. Keep the previous compatible release available.
- Review the register at release time and remove unused entries. See [local evidence](../evidence/dependency-checks.md) and [remaining milestones](MILESTONES.md#dependency-governance). Existing versions and tools have not received a full security audit.

## References

[OpenSSF evaluation guide](https://best.openssf.org/Concise-Guide-for-Evaluating-Open-Source-Software.html) · [Go vulnerability management](https://go.dev/doc/security/vuln/) · [Gradle dependency locking](https://docs.gradle.org/current/userguide/dependency_locking.html)
