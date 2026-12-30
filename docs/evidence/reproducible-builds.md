# Reproducible builds

30 December 2026 · [Build locks](../project/DEPENDENCIES.md#kotlin-build-locks) · [Rebuild a release](../operations/RELEASING.md#rebuild-a-release)

A reproducible build lets anyone confirm that a published file comes from the public source. The Kotlin SDK jars and the sidecar binary now come out identical, byte for byte.

## Published 0.1.0-alpha.1

The SDK was rebuilt from the release tag and compared with the files on Maven Central.

| Archive | Files | Contents | Archive checksum |
| --- | --- | --- | --- |
| Library | 275 | Identical | Different |
| Sources | 85 | Identical | Different |
| Documentation | 4 | Identical | Different |

Only the timestamps and the file order differed. Archives now use fixed timestamps, order and permissions, so later versions also match by checksum. The published image was not compared, because the test machine could not download it.

## Results

| Check | Result |
| --- | --- |
| SDK built in two folders, one with stricter file permissions | All three jars identical |
| Sidecar binary built in two folders | Identical |
| Wrong checksum recorded for Avro | Build refused |
| Coroutines raised from 1.10.1 to 1.10.2 without updating the lock | Build refused |

Lowering a version does not stop the build. Gradle raises it back to the locked version. The SDK inventory check compares the published metadata and is meant to catch that.

## Automatic checks

- `reproducible` builds the SDK twice in separate containers and folders, then compares the jars.
- `image` builds the sidecar again on the runner and compares it with the binary inside the image.

## Limits

- The whole image does not have a stable digest, because its layers contain build times. The sidecar binary inside does.
- The first checksums record what the repositories served on 30 December 2026. They detect later changes, not an earlier compromise.
- Gradle's plugin portal and Maven Central serve different descriptor files for the Kotlin plugin. They name the same dependency. The recorded checksum is for the portal, which the build uses.
