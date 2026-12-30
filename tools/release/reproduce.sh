#!/usr/bin/env bash
# Builds the Kotlin SDK twice from the current commit, in separate folders and
# containers, and compares the files. Pass a version to rebuild a release.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
version="${1:-0.1.0-SNAPSHOT}"
image=$(awk '$1 == "FROM" && $2 ~ /^gradle:/ { print $2; exit }' sdk/Dockerfile)
work=$(mktemp -d)
trap 'docker run --rm -v "$work:/work" "$image" rm -rf /work/one /work/two; rm -rf "$work"' EXIT
build() { # folder
  mkdir -p "$work/$1"
  git archive HEAD | tar x -C "$work/$1"
  docker run --rm -u root -v "$work/$1:/$1" -w "/$1/sdk/kotlin" "$image" \
    gradle --no-daemon --console=plain -q publishSdkPublicationToBundleRepository -PreleaseVersion="$version"
}
sums() { (cd "$work/$1/sdk/kotlin/build/libs" && sha256sum ./*.jar); }
build one & first=$!
build two/nested
wait "$first"
test "$(sums one | wc -l)" -eq 3
diff <(sums one) <(sums two/nested)
sums one
echo "REPRODUCIBLE $version"
