# Reproducible builds

30 December 2026 · [Build locks](../project/DEPENDENCIES.md#kotlin-build-locks) · [Rebuild a release](../operations/RELEASING.md#rebuild-a-release)

A reproducible build lets anyone confirm that a published file comes from the public source. The Kotlin SDK jars and the sidecar binary now come out identical, byte for byte.

## Published 0.1.0-alpha.6

On 2 January 2027, both parts were rebuilt from the release tag on another machine and compared with what was published. The [orders example](../../examples/orders/README.md) also ran with the published image and SDK.

| File | SHA-256 | Rebuild |
| --- | --- | --- |
| Library | `83c39d1748d8ffb74c88b3ab1f5e1dbd04bbec0574865078d2886841429797f5` | Identical |
| Sources | `dd204779ae8369ea7e6c744a805406090391ffca7616db9d7a9712d388d9be93` | Identical |
| Documentation | `3764a91ad61b11e02a2fb53c7cd15d6b69d5b6895cbe6a88438d1e65c581867c` | Identical |
| The program `/sidecar` in the x86-64 image | `91cc321fc6ee67dba7731a8e042f90d1075038aa0c19c574fa0b3c7c20378524` | Identical |

The ARM image was not compared, nor the SDK's `.pom` and Gradle module files.

## Published 0.1.0-alpha.5

On 2 January 2027, both parts were rebuilt from the release tag on another machine and compared with what was published.

| File | SHA-256 | Rebuild |
| --- | --- | --- |
| Library | `f276d85ed660006340dfa5eb25ca8673a0f62243591a1658597b600e5b6c6dbd` | Identical |
| Sources | `46f7013c1c3dc9855739a96f86fe2a8c9384e22fb21bfe236c755873ff47c232` | Identical |
| Documentation | `3764a91ad61b11e02a2fb53c7cd15d6b69d5b6895cbe6a88438d1e65c581867c` | Identical |
| The program `/sidecar` in the x86-64 image | `fcd07a55abbcc9d72f187d5de28273466eaa27834bd80b99cd074d0833bb6cb6` | Identical |

The three SDK files are also the same as in 0.1.0-alpha.4, because only the sidecar changed. The ARM image was not compared, nor the SDK's `.pom` and Gradle module files.

## Published 0.1.0-alpha.4

On 2 January 2027, both parts were rebuilt from the release tag on another machine and compared with what was published.

| File | SHA-256 | Rebuild |
| --- | --- | --- |
| Library | `f276d85ed660006340dfa5eb25ca8673a0f62243591a1658597b600e5b6c6dbd` | Identical |
| Sources | `46f7013c1c3dc9855739a96f86fe2a8c9384e22fb21bfe236c755873ff47c232` | Identical |
| Documentation | `3764a91ad61b11e02a2fb53c7cd15d6b69d5b6895cbe6a88438d1e65c581867c` | Identical |
| The program `/sidecar` in the x86-64 image | `d1a9a15f76e9faa99092ca984f825576544ac8ba8b93e647298640cdd9df7b9e` | Identical |

The ARM image was not compared, nor the SDK's `.pom` and Gradle module files.

## Published 0.1.0-alpha.2

On 1 January 2027, both parts were rebuilt from the release tag on another machine and compared with what was published.

| File | SHA-256 | Rebuild |
| --- | --- | --- |
| Library | `9eeb6f3e3bca4497c06f843db993711f74d1ef11f3d68a40bb0070842f14d518` | Identical |
| Sources | `24fdb2dff798826b8db13dbdb9fc047955d598db0cd69c1ae0b4785714d03112` | Identical |
| Documentation | `3e48010370302f4c55adfba87872d20b30569b4ee48fb2f99a4839a14392c592` | Identical |
| The program `/sidecar` in the image | `1f9414d4e0cb127468f6fe34a4e86003ace2d1587eef9b1e3ecb8b3c7836286f` | Identical |

The Gradle module file differed in one line, which names the Gradle version. The rebuild used 8.14.9 instead of the project's 8.13. The Maven description, the `.pom` file, was not compared, because Maven Central limited the downloads.

After this version the program also contains its own version number. To get the same file, build it with Go 1.27.5 and that number:

```bash
CGO_ENABLED=0 go -C engine build -trimpath -buildvcs=false -ldflags "-X main.version=VERSION" -o sidecar .
```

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
