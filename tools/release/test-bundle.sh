#!/usr/bin/env bash
# Run after sdk/test.ps1. Sign disposable copies only. Never contact the portal.
set -euo pipefail
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export GNUPGHOME="$work/key"
mkdir -m 700 "$GNUPGHOME"
gpg --batch --pinentry-mode loopback --passphrase '' --quick-generate-key 'Test <test@example.invalid>' rsa2048 sign 1d
SIGNING_PUBLIC_KEY=$(gpg --armor --export test@example.invalid)
export SIGNING_PUBLIC_KEY
unset GITHUB_ENV
version=0.1.0-rc.123
root=io/github/trydalv/pillion-kotlin
src="sdk/build/maven/$root/0.1.0-SNAPSHOT/pillion-kotlin-0.1.0-SNAPSHOT"
dir="$work/repo/$root/$version"
mkdir -p "$dir"
base="$dir/pillion-kotlin-$version"
sign() {
  gpg --batch --yes --armor --detach-sign "$1"
  sha256sum < "$1" | cut -d' ' -f1 > "$1.sha256"
}
for suffix in .jar -sources.jar -javadoc.jar .module .pom; do
  case "$suffix" in
    .module|.pom) sed "s/0.1.0-SNAPSHOT/$version/g" "$src$suffix" > "$base$suffix" ;;
    *) cp "$src$suffix" "$base$suffix" ;;
  esac
  sign "$base$suffix"
done
verify() {
  local archive="$work/$1.zip"
  (cd "$work/repo" && zip -q -r "$archive" io) || return 1
  pwsh -NoProfile -File tools/release/verify-bundle.ps1 -Version "$version" -Bundle "$archive"
}
reject() {
  if verify "$1" > "$work/log" 2>&1; then echo "Accepted $1" >&2; exit 1; fi
  grep -Fq "$2" "$work/log" || { cat "$work/log"; exit 1; }
}
verify good
mv "$base.jar.asc" "$work/sig"
reject unsigned 'Missing'
mv "$work/sig" "$base.jar.asc"
echo changed >> "$base.jar"
reject changed 'Invalid signature'
cp "$src.jar" "$base.jar"
sed -i "s/$version/0.1.0-rc.999/g" "$base.pom"
sign "$base.pom"
reject version 'Wrong Maven coordinates'
sed "s/0.1.0-SNAPSHOT/$version/g" "$src.pom" > "$base.pom"
sign "$base.pom"
zip -qd "$base-javadoc.jar" META-INF/NOTICE
sign "$base-javadoc.jar"
reject notice 'NOTICE missing'
echo BUNDLE_TEST_OK
