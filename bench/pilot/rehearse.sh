#!/usr/bin/env bash
# Rehearses the test application in a new local Kubernetes cluster and deletes the
# cluster afterwards. Needs Docker, kind, kubectl and curl. No account is used.
#   --no-build  use the images pillion:local, pillion-pilot:local and
#               pillion-pilot:previous as they are
#   --keep      keep the cluster, to look around
# KIND_CONFIG can name a configuration file for kind.
set -euo pipefail
cd "$(dirname "$0")/../.."
build=true keep=false
for option in "$@"; do
  case "$option" in
    --no-build) build=false ;;
    --keep) keep=true ;;
    *) echo "Unknown option $option" >&2; exit 2 ;;
  esac
done

# The last published release, where the upgrade starts. Change all three after a release.
previous=0.1.0-alpha.6
previous_image=ghcr.io/trydalv/pillion@sha256:f68be43db1a141ebb742daad07c8248d415bc3b8fb0826d9e2e6d0dc0794f2b3
previous_check=ready # Its readiness check. Releases before 0.1.0-alpha.6 need probe.

cluster=pillion-rehearsal
work=$(mktemp -d)
# A separate file, so that your own kubectl settings stay as they are.
export KUBECONFIG="$work/kubeconfig"
forward=""
say() { echo "$(date +%T) $*"; }
k() { kubectl -n pillion-test "$@"; }
finish() {
  result=$?
  trap - EXIT
  if [ -n "$forward" ]; then kill "$forward" 2>/dev/null || true; fi
  if [ "$result" -ne 0 ] && [ -s "$KUBECONFIG" ]; then
    say "FAILED. The state of the cluster:"
    k get pods -o wide || true
    k get events --sort-by=.lastTimestamp | tail -20 || true
    for name in kafka pilot-publisher pilot-consumer pilot-native; do
      echo "--- $name"
      k logs "deployment/$name" --all-containers --tail=30 || true
      k logs "deployment/$name" --all-containers --tail=30 --previous 2>/dev/null || true
    done
  fi
  if [ "$keep" = true ] && [ -s "$KUBECONFIG" ]; then
    echo "The cluster still runs. Use it with: export KUBECONFIG=$KUBECONFIG"
    echo "Delete it with: kind delete cluster --name $cluster"
  else
    kind delete cluster --name "$cluster" || true
    rm -rf "$work"
  fi
  exit "$result"
}

if kind get clusters 2>/dev/null | grep -qx "$cluster"; then
  echo "A cluster called $cluster exists already. Delete it with: kind delete cluster --name $cluster" >&2
  exit 1
fi
trap finish EXIT

if [ "$build" = true ]; then
  say "Build the images"
  docker build -q -f deployment/confluent/Dockerfile -t pillion:local .
  docker build -q -f sdk/Dockerfile --target pilot -t pillion-pilot:local .
  docker build -q -f sdk/Dockerfile --target pilot --build-arg "SDK_VERSION=$previous" -t pillion-pilot:previous .
fi
# kind can fail to load an image for several platforms. Building on it gives one for this machine.
echo "FROM $previous_image" | docker build -q -t pillion:previous -

say "Check both versions against both configurations"
# Keep the kubeconfig out of the mount. Kustomize must hash the changed file
# before the rollout so each replica keeps the file its image was tested with.
configs="$work/configs"
mkdir -p "$configs/previous" "$configs/local"
cp -R bench/pilot/k8s/base "$configs/base"
for overlay in previous local; do
  cp bench/pilot/k8s/local/{kustomization.yaml,kafka.yaml,sidecar.json} "$configs/$overlay/"
done
sed 's/"PollRecords": 500/"PollRecords": 250/' "$configs/previous/sidecar.json" > "$configs/local/sidecar.json"
for version in previous local; do
  for overlay in previous local; do
    docker run --rm --network none --read-only -v "$configs:/config:ro" "pillion:$version" -action=check "/config/$overlay/sidecar.json"
  done
done
docker run --rm --network none --read-only -v "$configs:/config:ro" pillion:local -action=compare \
  /config/previous/sidecar.json /config/local/sidecar.json | grep -Fx 'RESULT TUNING'

say "Create the cluster"
if [ -n "${KIND_CONFIG:-}" ]; then
  kind create cluster --name "$cluster" --wait 120s --config "$KIND_CONFIG"
else
  kind create cluster --name "$cluster" --wait 120s
fi
kind load docker-image --name "$cluster" pillion:local pillion:previous pillion-pilot:local pillion-pilot:previous

# Applies everything with these versions of the sidecar and the SDK, each "previous" or
# "local", like a commit in Git. The native client never changes, so that it can compare.
deploy() {
  local check=rollout
  if [ "$1" = previous ]; then check=$previous_check; fi
  kubectl kustomize "$configs/$1" | sed \
    -e "s|image: pillion:local|image: pillion:$1|" -e "s|-action=rollout|-action=$check|" \
    -e "/^  name: pilot-native\$/,/^---\$/!s|image: pillion-pilot:local|image: pillion-pilot:$2|" |
    kubectl apply -f -
}

say "Start Kafka and the test application with $previous"
kubectl create namespace pillion-test
deploy previous previous
ready() { for name in kafka pilot-publisher pilot-consumer pilot-native; do k rollout status "deployment/$name" --timeout=240s; done; }
ready

connect() {
  if [ -n "$forward" ]; then kill "$forward"; fi
  : > "$work/$1"
  kubectl -n pillion-test port-forward "deployment/$1" :8080 > "$work/$1" &
  forward=$!
  for _ in $(seq 30); do
    port=$(sed -n 's/^Forwarding from 127.0.0.1:\([0-9]*\) .*/\1/p' "$work/$1")
    if [ -n "$port" ]; then return; fi
    sleep 1
  done
  echo "No connection to $1" >&2
  return 1
}
api() { curl --silent --show-error --fail-with-body --noproxy '*' --max-time 60 "$@"; }
post() { api -X POST "localhost:$port/$1"; }

# Waits until the report, for example "report?run=abc", finds nothing wrong.
passes() {
  local report=""
  for _ in $(seq 60); do
    report=$(api "localhost:$port/$1")
    local result="${report##*$'\n'}"
    if [[ "$result" == "RESULT OK" ]] ||
       [[ "${2:-}" == interrupted && "$result" == "RESULT OK, but Kafka never confirmed "* ]]; then
      echo "$report"
      return
    fi
    sleep 3
  done
  echo "$report"
  echo "The report did not become OK" >&2
  return 1
}
start() { run=$(post "$1" | sed -n 's/^Run \([^ ]*\).*/\1/p'); test -n "$run"; }

pod() { k get pods -l "app.kubernetes.io/name=$1" -o name; }
# Fails unless the only pod of this deployment runs these versions.
runs() {
  local name sidecar=dev sdk=0.1.0-SNAPSHOT
  if [ "$2" = previous ]; then sidecar=$previous; fi
  if [ "$3" = previous ]; then sdk=$previous; fi
  name=$(pod "$1")
  k logs "$name" -c pillion | grep '"serving"' | grep -F "\"version\":\"$sidecar\"" > /dev/null
  k exec "$name" -c application -- test -f "lib/pillion-kotlin-$sdk.jar"
}
# Waits until the consumer that runs now has handled 200 events of this run.
handles() {
  local name count
  name=$(pod pilot-consumer)
  for _ in $(seq 60); do
    count=$(k exec "$name" -c application -- sh -c "cat /data/got-pillion.${name#pod/}.*.log | grep -c '^$1/' || true")
    if [ "${count:-0}" -ge 200 ]; then return; fi
    sleep 1
  done
  echo "The new consumer handled only ${count:-0} events of run $1" >&2
  return 1
}

say "Upgrade and go back while events flow"
# The native client publishes without a break. Pillion publishes until its pod is replaced.
connect pilot-native
start 'publish?count=0&rate=100'
steady=$run
connect pilot-publisher
start 'publish?count=0&rate=100'
handles "$steady"
handles "$run"
for versions in "local local" "previous previous" "local previous" "previous local" "local local"; do
  read -r sidecar sdk <<< "$versions"
  say "- sidecar $sidecar, SDK $sdk"
  old=$(pod pilot-publisher; pod pilot-consumer)
  deploy "$sidecar" "$sdk"
  ready
  # shellcheck disable=SC2086 # two names
  k wait --for=delete $old --timeout=90s
  for name in pilot-publisher pilot-consumer; do runs "$name" "$sidecar" "$sdk"; done
  connect pilot-publisher
  start 'publish?count=0&rate=100'
  handles "$steady"
  handles "$run"
done
post stop
connect pilot-native
post stop
passes report # of all runs. Kafka has to confirm every event, because no pod was killed.
connect pilot-publisher # It is not replaced from here on, so one connection is enough.

say "Publish while pods are deleted, added and killed"
start 'publish?count=0&rate=200'
sleep 10
say "- delete the consumer's pod"
k delete pod -l app.kubernetes.io/name=pilot-consumer
ready
sleep 5
say "- delete it by force"
k delete pod -l app.kubernetes.io/name=pilot-consumer --grace-period=0 --force
ready
sleep 5
say "- two consumers, and one again"
k scale deployment pilot-consumer --replicas=2
ready
sleep 5
k scale deployment pilot-consumer --replicas=1
sleep 5
say "- kill both sidecars"
docker exec "$cluster-control-plane" sh -c \
  'ids=$(crictl ps --name "^pillion$" -q); test "$(echo "$ids" | wc -w)" -eq 2; for id in $ids; do crictl stop --timeout 0 "$id"; done'
sleep 20
ready
post stop
passes "report?run=$run" interrupted

say "Roll out a version that never opens its subscription"
# The application itself says that it is ready. Only the sidecar knows better.
start 'publish?count=0&rate=200'
old=$(k get pods -l app.kubernetes.io/name=pilot-consumer -o name)
test "$(echo "$old" | wc -w)" -eq 1
k set env deployment/pilot-consumer -c application CONSUME=false
if k rollout status deployment/pilot-consumer --timeout=45s; then echo "The rollout went on" >&2; exit 1; fi
new=$(k get pods -l app.kubernetes.io/name=pilot-consumer -o name | grep -vx "$old")
is_ready() { k get "$1" -o "jsonpath={.status.$2[?(@.name=='$3')].ready}"; }
test "$(is_ready "$new" containerStatuses application)" = true
test "$(is_ready "$new" initContainerStatuses pillion)" = false
test "$(is_ready "$old" initContainerStatuses pillion)" = true
post stop
passes "report?run=$run" # the old pod still reads everything
k rollout undo deployment/pilot-consumer
ready
test "$(is_ready "$old" initContainerStatuses pillion)" = true # never replaced
k wait --for=delete "$new" --timeout=90s

say "Hold a candidate that opens its stream but cannot contact Kafka"
start 'publish?count=0&rate=200'
k create configmap unreachable-broker --from-literal=sidecar.json="$(sed 's/kafka:29092/127.0.0.1:1/' "$configs/local/sidecar.json")"
k patch deployment pilot-consumer -p '{"spec":{"template":{"spec":{"volumes":[{"name":"config","configMap":{"name":"unreachable-broker"}}]}}}}'
for _ in $(seq 60); do
  new=$(k get pods -l app.kubernetes.io/name=pilot-consumer -o name | grep -vx "$old" || true)
  if [ -n "$new" ] && [ "$(is_ready "$new" containerStatuses application)" = true ]; then break; fi
  sleep 1
done
test -n "$new"
# Start the observation window after the new subscription opens.
k exec "$new" -c pillion -- /sidecar -action=ready /etc/sidecar/sidecar.json
began=$SECONDS
if k rollout status deployment/pilot-consumer --timeout=45s; then echo "The unreachable candidate replaced a worker" >&2; exit 1; fi
if (( SECONDS - began < 35 )); then echo "Rollout watch ended before the observation window" >&2; exit 1; fi
k exec "$new" -c pillion -- /sidecar -action=ready /etc/sidecar/sidecar.json
test "$(is_ready "$new" initContainerStatuses pillion)" = false
test "$(is_ready "$old" initContainerStatuses pillion)" = true
post stop
passes "report?run=$run"
k rollout undo deployment/pilot-consumer
ready
k wait --for=delete "$new" --timeout=90s
test "$(is_ready "$old" initContainerStatuses pillion)" = true

say "Check the size boundary in both directions"
for size in 1000000 1100000; do
  start "publish?count=1&size=$size"
  passes "report?run=$run"
done

say "Let the handler fail for one event"
post 'handler?fail=500'
start 'publish?count=1000&rate=200'
for _ in $(seq 60); do
  if k logs deployment/pilot-consumer -c pillion | grep -q 'event=record_blocked'; then blocked=true; break; fi
  sleep 1
done
if [ "${blocked:-false}" != true ]; then echo "The sidecar did not report a blocked event" >&2; exit 1; fi
# This also proves that the report notices a missing event.
report=$(api "localhost:$port/report?run=$run")
if [[ "$report" == *"RESULT OK"* ]]; then echo "The report missed the blocked event" >&2; exit 1; fi
post handler
passes "report?run=$run"

say "Read the same topic again, like a real one"
k scale deployment pilot-consumer pilot-native --replicas=0
for _ in $(seq 90); do
  if [ -z "$(k get pods -l 'app.kubernetes.io/name in (pilot-consumer,pilot-native)' -o name)" ]; then break; fi
  sleep 1
done
k create configmap real-topic --from-literal=sidecar.json="$(sed 's/pillion-test-pillion/real-pillion/' "$configs/local/sidecar.json")"
k patch deployment pilot-consumer -p '{"spec":{"replicas":1,"template":{"spec":{
  "volumes":[{"name":"config","configMap":{"name":"real-topic"}}],
  "containers":[{"name":"application","env":[{"name":"COUNT_ONLY","value":"true"},{"name":"COUNT_RUN","value":"rehearsal"}]}]}}}}'
k patch deployment pilot-native -p '{"spec":{"replicas":1,"template":{"spec":{
  "containers":[{"name":"application","env":[{"name":"COUNT_ONLY","value":"true"},{"name":"COUNT_RUN","value":"rehearsal"},{"name":"GROUP","value":"real-native"}]}]}}}}'
ready
for name in pilot-consumer pilot-native; do
  connect "$name"
  for path in publish stop handler; do
    status=$(curl --silent --noproxy '*' --max-time 60 -o /dev/null -w '%{http_code}' -X POST "localhost:$port/$path")
    if [ "$status" != 404 ]; then echo "$name answers $status to /$path, although it should only read" >&2; exit 1; fi
  done
done
passes report
say "REHEARSAL_OK"
