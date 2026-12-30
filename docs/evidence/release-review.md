# First release review

30 December 2026 · [Policy](../project/DEPENDENCIES.md) · [Earlier Go checks](dependency-checks.md)

Vulnerabilities and licenses of what the first release would ship: the sidecar image and the Kotlin SDK. Scanned with osv-scanner 2.8.1 against the OSV database of the same day. A module with known vulnerabilities was scanned as a control and was reported.

## Vulnerabilities

| Component | Before | After |
| --- | --- | --- |
| Sidecar | 3 advisories in OpenTelemetry 1.47.0 | 1 listed, not applicable |
| Kotlin SDK runtime | Advisories in Jackson, Guava, gRPC and Commons Lang | None |
| Netty inside `grpc-netty-shaded` | 4.1.110 with many advisories | 4.2.17, none |
| Kotlin build plugins | 1 advisory | 1, accepted for now |

**Exposure was low.** The SDK opens one plaintext connection to its own sidecar on loopback, and Jackson only parses schemas from the platform's catalog. The scanners of teams that use the SDK would still report these findings.

**Still listed**

- `GHSA-fjhj-hvgg-j937` on `otlptrace` 1.48.0. The advisory limits that module to versions before 1.3.0. The exporter the engine uses, `otlptracegrpc`, is fixed in 1.48.0.
- `GHSA-r937-wjx7-w2jp` on the Kotlin Gradle plugin 2.1.20, through build cache metadata. The plugin is not shipped and the build uses no shared cache. The fix needs Kotlin 2.4.20, which would also raise the Kotlin version for SDK users.

## Updates

| Module | From | To |
| --- | --- | --- |
| OpenTelemetry Go | 1.47.0 | 1.48.0 |
| gRPC Go, required by OpenTelemetry | 1.83.2 | 1.85.0 |
| Avro | 1.12.0 | 1.12.2 |
| gRPC Java | 1.71.0 | 1.86.0 |
| Protobuf Java and Kotlin | 3.25.6 | 3.25.9 |
| Jackson Databind | 2.17.2, through Avro | 2.22.4, direct |

**Review record for `jackson-databind`.** Avro 1.12.2 asks for 2.22.1, which has known vulnerabilities fixed by 2.22.3. A direct runtime dependency is the only way to raise the version for both Maven and Gradle users. It adds no new library because Avro already brings it in. The code does not import it. Apache-2.0, maintained by FasterXML. Remove it once Avro asks for a fixed version.

OpenTelemetry also moves the indirect `cenkalti/backoff` from v5 to v7, from the same upstream.

## Licenses

| Component | Licenses |
| --- | --- |
| Sidecar, 32 Go modules and the Go standard library | Apache-2.0, BSD-3-Clause and MIT |
| CA bundle in the image, Mozilla certificates packaged by Debian | MPL-2.0, with Debian's scripts under GPL-2.0 or later and not shipped |
| Kotlin SDK, 36 runtime artifacts | Apache-2.0, BSD-3-Clause and MIT, plus `javax.annotation-api` under CDDL or GPLv2 with the classpath exception |

No license blocks an Apache-2.0 release. The SDK refers to its dependencies and does not bundle them. The image does contain compiled Go modules, and their licenses require the notices to ship with it. The build now adds the project license and `/THIRD-PARTY-NOTICES`, generated from the packages compiled into the binary and the CA bundle. The SDK jars contain the project license.

## Before publishing

- [x] Add the project license and third-party notices to the image, and the license to the SDK jars.
- [x] Publish the SDK as `io.github.trydalv:pillion-kotlin`. Maven Central does not accept new `com.github` groups.
- [x] Add the Maven metadata, documentation jar and signing. `gradle centralBundle` builds the archive to upload, and refuses a snapshot or an unsigned build.
- [x] Start with `0.1.0-alpha.1`. The image goes to the GitHub container registry and the SDK to Maven Central.
- [x] Verify the namespace on Maven Central.
- [x] Add a [release workflow](../operations/RELEASING.md) that a maintainer approves before anything is published.
- [ ] Create the signing key and the protected `release` environment. Only the repository owner can do this.
