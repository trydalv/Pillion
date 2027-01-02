# Releasing

[Documentation](../README.md) · [Workflow](../../.github/workflows/release.yaml) · [First release review](../evidence/release-review.md) · [Second](../evidence/release-review-2.md) · [Third](../evidence/release-review-3.md) · [Fourth](../evidence/release-review-4.md) · [Fifth](../evidence/release-review-5.md) · [Sixth](../evidence/release-review-6.md)

A version tag on main starts the release. The image goes to `ghcr.io/trydalv/pillion` and the Kotlin SDK to Maven Central as `io.github.trydalv:pillion-kotlin`.

## Release a version

Published Maven versions can never be changed or removed. Test first and use a new version for every fix.

1. Check that the review for this release is complete and main is green. The [example](../../examples/orders/README.md) has to name the new version in `compose.yaml` and `build.gradle.kts` before the tag. Describe what is new in the [release page's layout](../../tools/release/notes.md).
2. Tag the commit and push the tag.

   ```powershell
   git switch main
   git pull
   git tag v0.1.0-alpha.1
   git push origin v0.1.0-alpha.1
   ```

3. Wait for the checks. The workflow runs all of them again on the tagged commit.
4. Approve the `release` environment in the workflow run. This publishes the image.
5. Open the [Maven Central deployments](https://central.sonatype.com/publishing/deployments). Publish the SDK, or drop it if something is wrong.
6. Review the draft on the GitHub releases page and publish it. The [layout](../../tools/release/notes.md) is filled in for you. Shorten the list of changes if it is long.
7. Put the new version in the [README](../../README.md) and its [version badge](../assets/version.svg). Search for the old number, and keep it where the text is about that version.
8. Let the [rehearsal](../../bench/pilot/rehearse.sh) start with the new version, so that the next changes are tested against it. Change `previous`, `previous_image` and `previous_check` at its top, and the [table of versions](OPERATIONS.md#which-versions-work-together). Do this after both the image and the SDK are public, because the rehearsal downloads them.

Before upload the workflow checks the signed ZIP directly. It verifies the versioned Maven paths, coordinates, checksums, signatures, binary, sources and documentation against the checkout. The uploader compares the ZIP digest again. A failed check stops the release. After `sdk/test.ps1`, run `bash tools/release/test-bundle.sh` on Linux to exercise a temporary test key and modified copies without portal access.

The workflow uploads the SDK first because an upload can still be dropped. If Maven Central rejects it, nothing else is published. The published images are the ones the checks built and tested, one for x86-64 and one for ARM. Docker picks the right one for the version. The tags that end in `-amd64` and `-arm64` are its two parts.

If a step after the SDK upload fails, drop the deployment in the portal before running the job again.

## Rebuild a release

From version `0.1.0-alpha.2`, anyone can rebuild the SDK and get the same files. Check out the tag and pass its version. Docker is needed.

```bash
bash tools/release/reproduce.sh 0.1.0-alpha.2
```

It builds twice and prints the checksums. Compare them with the files on Maven Central. Signatures differ on every signing. See the [evidence](../evidence/reproducible-builds.md).

## Set up once

**GitHub environment.** Under **Settings → Environments**, create `release`.

- Add yourself as a required reviewer. **Without a reviewer, a tag publishes the image immediately.**
- Limit deployment to tags matching `v*`.
- Add these environment secrets. Do not add them as repository secrets, because other workflows could then read them.

| Secret | Value |
| --- | --- |
| `SIGNING_KEY` | The private signing key in ASCII armor |
| `SIGNING_PASSWORD` | The password of that key |
| `CENTRAL_USERNAME`, `CENTRAL_PASSWORD` | A [user token](https://central.sonatype.org/publish/generate-portal-token/) from the Maven Central portal, not your sign-in |

**Public verification key.** Add the release environment **variable** `SIGNING_PUBLIC_KEY` with the full ASCII-armored output of `gpg --armor --export KEY_ID`. Check its fingerprint against the approved signer and update it during rotation. The verification step receives only this public key. Missing or mismatched keys stop the release before upload.

**Signing key.** Create it on your own computer with GnuPG. Git for Windows includes it in Git Bash. The name and email you enter become public.

```bash
gpg --full-generate-key
```

```bash
gpg --list-secret-keys --keyid-format long
```

Publish the public key so Maven Central can verify the signatures. Replace `KEY_ID`.

```bash
gpg --keyserver keyserver.ubuntu.com --send-keys KEY_ID
```

Copy the private key to the clipboard and paste it into `SIGNING_KEY`. Never paste it anywhere else.

```bash
gpg --armor --export-secret-keys KEY_ID | clip
```

Keep a backup of the key and its password in a password manager.

**Image visibility.** The first image was public as soon as the workflow pushed it. Treat approval as publication.
