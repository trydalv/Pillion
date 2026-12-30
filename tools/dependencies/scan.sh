#!/usr/bin/env bash
# Scans the Go code and the locked SDK libraries and build plugins for known
# vulnerabilities. Pass an image to scan that too. Needs Linux and Go.
set -euo pipefail
cd "$(dirname "$0")/../.."
bin=$(mktemp -d)
trap 'rm -rf "$bin"' EXIT
GOBIN="$bin" go install golang.org/x/vuln/cmd/govulncheck@v1.11.0
GOBIN="$bin" go install github.com/google/osv-scanner/v2/cmd/osv-scanner@v2.8.1
result=0

# Reports only Go vulnerabilities that the code can reach. It reads the language
# version from the go command on PATH, so use the selected toolchain directly.
for dir in engine contract/go; do
  (cd "$dir" && PATH="$(go env GOROOT)/bin:$PATH" CGO_ENABLED=0 GOFLAGS=-mod=readonly "$bin/govulncheck" ./...) || result=1
done

# Reports every affected version. Accepted findings are in osv-scanner.toml.
"$bin/osv-scanner" scan source --no-resolve --config tools/dependencies/osv-scanner.toml \
  -L engine/go.mod -L contract/go/go.mod \
  -L sdk/kotlin/gradle.lockfile -L sdk/kotlin/buildscript-gradle.lockfile || result=1
if [ $# -gt 0 ]; then
  # The image has no base image to look up.
  "$bin/osv-scanner" scan image --x-disable-plugins baseimage --config tools/dependencies/osv-scanner.toml "$1" || result=1
fi
exit "$result"
