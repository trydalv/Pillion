#!/usr/bin/env bash
# Runs the example as it is, with the sidecar image and the SDK of this checkout in place
# of the published ones. Needs Docker on Linux. Usage: examples/test.sh image
set -euo pipefail
cd "$(dirname "$0")/.."
gradle=gradle:8.13-jdk21@sha256:67b8c4bfd2b064e58a7307e2da1fc3881bc03ecc7a57cf61d8b570a02ebfaea2
published=$(sed -n 's/^ *image: \(ghcr.io[^ ]*\)$/\1/p' examples/orders/compose.yaml)
version=$(sed -n 's/.*pillion-kotlin:\([^"]*\)".*/\1/p' examples/orders/build.gradle.kts)
[ "${published##*:}" = "$version" ] || { echo "The example names two versions: ${published##*:} and $version"; exit 1; }
docker tag "$1" "$published"

compose=(docker compose -f examples/orders/compose.yaml)
trap '"${compose[@]}" logs pillion; "${compose[@]}" down -v' EXIT
"${compose[@]}" up -d --wait
# On the network of the host, like an application in an editor.
docker run --rm --network host -v "$PWD:/src:ro" -e version="$version" "$gradle" bash -euc '
  mkdir /tmp/work && cp -r /src/sdk /src/proto /src/examples /tmp/work && cd /tmp/work
  gradle --no-daemon -q -p sdk/kotlin publishToMavenLocal -PreleaseVersion="$version"
  echo "allprojects { repositories { mavenLocal() } }" > local.gradle
  cd examples/orders && gradle --no-daemon -q -I ../../local.gradle run' | tee /dev/stderr > /tmp/example.log
sent=$(sed -n 's/^PUBLISHED \(order-.*\)-created$/\1/p' /tmp/example.log | sort)
handled=$(sed -n 's/^Handled Order(id=\(order-[^,]*\), .*/\1/p' /tmp/example.log | sort)
[ "$(sort -u <<< "$sent" | wc -l)" = 3 ] || { echo "The example did not publish three different orders"; exit 1; }
[ "$handled" = "$sent" ] || { echo "The handled orders are not the published ones"; exit 1; }
echo "EXAMPLE_OK version=$version"
