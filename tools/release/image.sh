#!/usr/bin/env bash
# Publishes the two tested images, sidecar:amd64 and sidecar:arm64, under one name.
# Docker then picks the right one. In a workflow, IMAGE gets the name with its digest.
# Usage: image.sh registry/name:version
set -euo pipefail
image=$1
for arch in amd64 arm64; do
  docker tag "sidecar:$arch" "$image-$arch"
  docker push "$image-$arch"
done
docker buildx imagetools create -t "$image" "$image-amd64" "$image-arm64"
digest=$(docker buildx imagetools inspect "$image" --format '{{.Manifest.Digest}}')
[[ "$digest" =~ ^sha256:[0-9a-f]{64}$ ]] || { echo "No digest for $image"; exit 1; }
echo "IMAGE=${image%:*}@$digest" | tee -a "${GITHUB_ENV:-/dev/null}"
