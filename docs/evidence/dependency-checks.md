# Dependency checks and Go updates

29 December 2026 · Working tree on `feature/m3-delivery-engin` based on `dbcc9b1` · [Policy](../project/DEPENDENCIES.md) · [Release checks](../project/MILESTONES.md#dependency-governance)

## Local result

The initial Linux amd64 source scan with cgo off reported 12 symbol-level advisories in the engine and nine in the contract. All nine contract findings also appeared in the engine. The scan covers commands such as the contract probe alongside the library packages. It does not establish whether an advisory is exploitable in a deployed worker.

The final scan reported **No vulnerabilities found** for each module with Go 1.27.5 and govulncheck v1.11.0. No advisory was suppressed. The verdict applies to this scan, database and target only. It excludes Kotlin, deployment images, benchmark and simulator modules. Their review remains open.

| Component | Original | Final | Scope |
| --- | --- | --- | --- |
| Go module minimum | 1.23 | 1.26.0 | Engine and contract, required by updated dependency graph |
| Go builder | 1.24 Bookworm | 1.27.5 Bookworm pinned by image index digest | Engine, SDK test, interop, deployment and benchmark builds |
| gRPC Go | 1.71.0 | 1.83.2 | Engine and contract |
| Go Protobuf runtime | 1.36.6 | 1.36.12 engine, 1.36.11 contract | Resolved separately. Existing generated bindings retained |
| OpenTelemetry Go SDK and gRPC trace exporter | 1.35.0 | 1.47.0 | Engine |
| golang.org/x/net | 0.35.0 engine, 0.34.0 contract | 0.64.0 | Indirect |
| github.com/klauspost/compress | 1.18.0 | 1.20.2 | Indirect, Kafka compression |

The original findings were GO-2026-7052, 6865, 6617, 6612, 6611, 6603, 6505, 6443, 6348, 6061, 4762 and 4394. A rescan still flagged [GO-2026-6443](https://pkg.go.dev/vuln/GO-2026-6443) on gRPC 1.83.1 and identified [GO-2026-6974](https://pkg.go.dev/vuln/GO-2026-6974) on OpenTelemetry 1.45.0. Both were addressed before the final run.

## Review record

The [checker](../../tools/dependencies/) is repository code using the Go standard library. Its [register](../../tools/dependencies/policy.json) introduces no new runtime approvals or exceptions. The SDK, public protocol and franz-go version are unchanged. Review the [Go inventory](../../tools/dependencies/go.txt) for indirect changes including the newer retry library pulled in by the trace exporter. Existing application policy still owns Kafka retries.

The proposed CI scanner is [golang.org/x/vuln/cmd/govulncheck](https://pkg.go.dev/golang.org/x/vuln/cmd/govulncheck) v1.11.0, the Go project's BSD-3-Clause tool. Platform maintainers own updates. It checks call paths against published advisories. The job downloads the tool through Go module verification, reads source and accesses the Go vulnerability database. It has read-only repository permissions and no publishing step. The scanner is excluded from both delivered artifacts. A maintainer must review the CI change before merge. If the scanner fails, retain the findings, repair the check and rescan before release. Do not restore an affected release as a routine workaround.

## Reproduction and evidence

- Ran `go mod tidy -diff`, `go mod verify`, `go vet ./...` and `go test -count=1 ./...` in the engine, contract and checker modules. Passed. The checker tests cover routine upgrades, unregistered modules, major changes, test receiver imports, scheduler isolation, unexpected replacements, API exposure, Maven metadata divergence and expiring exceptions.
- Repeated the engine and contract tests with `go test -count=3 -shuffle=on ./...`. The contract session framing fuzz run passed 264,522 executions over five seconds. The standalone engine config tests and `./deployment/verify.ps1` passed.
- Ran the [documented inventory commands](../project/DEPENDENCIES.md#automated-checks) and compared against both inventories. The 38 Go rows count modules separately per project. All eight SDK entries matched both the previous export and the freshly built Maven POM and Gradle module metadata. See the [SDK inventory](../../tools/dependencies/sdk.txt).
- Installed `golang.org/x/vuln/cmd/govulncheck@v1.11.0` outside the repository. Ran `govulncheck ./...` from `engine` and `contract/go` with GOOS=linux, GOARCH=amd64, CGO_ENABLED=0, GOWORK=off and GOFLAGS=-mod=readonly. Built the engine with `go build -mod=readonly -trimpath` and confirmed the Linux target and cgo setting with `go version -m`.
- Ran `go run .` in `engine/simulator`. It passed with 3,900 confirmed records, 3,899 processed normally, one unique quarantine, two copies, one replay and zero missing. This test used a simulated Kafka cluster.
- Checked the workflow with actionlint v1.7.7. The local Docker CLI could inspect the Go builder manifest but the session lacked access to the Docker Desktop engine pipe. A host attempt exposed duplicate Docker command matches before Compose started. The three affected scripts now prefer docker.exe on Windows and select one application. Each launcher successfully ran `docker --version` on Windows PowerShell 5.1 and PowerShell 7 with both paths present.

## Docker verification after the upgrades

The host ran both scripts with the pinned Go 1.27.5 Bookworm builder. Both disposable Compose networks and their test images were removed. Logs are ignored by Git.

| Command | Evidence |
| --- | --- |
| `.\engine\recovery.ps1` | `m6-7ebf0f4a8efb` exited 0 with race detection. Leader 2 replaced leader 1. In 30.06 seconds of publication, 14,300 records were confirmed, 14,299 processed normally and one unique record quarantined. Two copies led to one replay. No records were missing. TestM6Recovery took 124.72 seconds. |
| `.\sdk\test.ps1` | `m4-e38ff7dfc1` reported M4_KOTLIN_OK with 132 unique identities, one rejection and one retry. M4_GO_OK independently verified 132. M4_SDK_OK confirmed completion. |
| `.\sdk\verify.ps1` and the SDK inventory check | The new 0.1.0-SNAPSHOT passed the source comparison and matched three API and five runtime entries. |

The crash test observed one synthetic effect across three attempts after killing the application once and the sidecar twice. The ordered head exhausted three attempts. Five outage rejections produced no unsafe commits. These recovery results establish a local regression check only.

Hosted CI and the separate interop, release-image and benchmark builds still need verification on the candidate revision. The [Kotlin subscription lifecycle experiment](lifecycle.md) subsequently verified the same inventories with the updated SDK.
