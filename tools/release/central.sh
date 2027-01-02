#!/usr/bin/env bash
# Upload a signed bundle to the Maven Central portal and wait for validation.
# Nothing becomes public. A maintainer publishes or drops it in the portal.
set -euo pipefail
bundle=$1 name=$2 expected=$3
[[ "$expected" =~ ^[0-9A-Fa-f]{64}$ && "$(sha256sum < "$bundle" | cut -d" " -f1)" == "${expected,,}" ]] || { echo "Bundle changed after verification" >&2; exit 1; }
api=${CENTRAL_API:-https://central.sonatype.com/api/v1/publisher}
wait=${CENTRAL_WAIT:-10}
: "${CENTRAL_USERNAME:?}" "${CENTRAL_PASSWORD:?}"
token=$(printf '%s:%s' "$CENTRAL_USERNAME" "$CENTRAL_PASSWORD" | base64 -w0)
# Read the header from standard input to keep the token out of the process list.
call() { printf 'Authorization: Bearer %s\n' "$token" | curl -sS --fail-with-body --max-time 300 -H @- "$@"; }

id=$(call -F "bundle=@$bundle" "$api/upload?publishingType=USER_MANAGED&name=$(jq -rn --arg n "$name" '$n|@uri')")
echo "Uploaded deployment $id"
for _ in $(seq 60); do
    sleep "$wait"
    status=$(call -X POST "$api/status?id=$id") || continue
    state=$(jq -r .deploymentState <<< "$status")
    echo "$state"
    case $state in
        VALIDATED) echo "Publish or drop it at https://central.sonatype.com/publishing/deployments"; exit 0 ;;
        FAILED) jq .errors <<< "$status"; exit 1 ;;
    esac
done
echo "Validation did not finish. Check the portal." >&2
exit 1
