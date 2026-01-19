# Kafka Sidecar Testing

This directory contains test deployments for the Kafka sidecar in Kubernetes.

## Test Approaches

### 1. Port-Forward Test (Laptop → K8s)

**What it tests:** Sidecar deployment in K8s, accessed from laptop via port-forward

**Architecture:**
```
Laptop (test client) → port-forward → K8s (sidecar) → Kafka
```

**Run:**
```bash
./deployment/scripts/test-k8s-deployment.sh
```

**Pros:**
- Fast iteration (no need to build test client image)
- Easy debugging (client runs locally)
- Quick feedback

**Cons:**
- Not "true" production scenario
- Requires port-forward

**Files used:**
- `test-deployment.yaml` - Sidecar + empty test-client container

---

### 2. In-Cluster Test (K8s Job)

**What it tests:** Both sidecar and test client running in K8s (production-like)

**Architecture:**
```
K8s Job (test client) → K8s Service → K8s Pod (sidecar) → Kafka
```

**Run:**
```bash
./deployment/scripts/test-k8s-in-cluster.sh
```

**Pros:**
- True production scenario
- Tests Kubernetes Service DNS resolution
- Tests pod-to-pod networking
- No port-forward needed

**Cons:**
- Slower (builds 2 images)
- Harder to debug (client in cluster)
- Must view logs via kubectl

**Files used:**
- `test-deployment.yaml` - Sidecar deployment
- `test-job.yaml` - Test client as a Job
- `../docker/Dockerfile` - Sidecar image
- `../docker/Dockerfile.test-client` - Test client image

---

## Files in This Directory

### test-deployment.yaml
All-in-one test deployment with:
- **ConfigMap** - Kafka configuration
- **Deployment** - Sidecar + test-client containers (2 containers in 1 pod)
- **Service** - Exposes sidecar on ports 7000 (TCP) and 9092 (metrics)

The `test-client` container is just `alpine:latest` with `sleep infinity` for manual testing.

### test-job.yaml
Kubernetes Job that runs the standalone test application inside the cluster.

- Connects to sidecar via Service DNS: `kafka-sidecar-test:7000`
- Runs to completion (not a long-running service)
- Logs show test results
- Auto-cleanup after 1 hour (TTL)

---

## Quick Start

### Port-Forward Test (Recommended for Development)
```bash
# One command - builds, deploys, and tests
./deployment/scripts/test-k8s-deployment.sh

# Expected: ~5-10 minutes total
# Result: Produces 3 messages, consumes all available messages
```

### In-Cluster Test (Recommended for CI/CD)
```bash
# One command - builds both images, deploys, and tests
./deployment/scripts/test-k8s-in-cluster.sh

# Expected: ~7-12 minutes total (builds 2 images)
# Result: Job completes, view logs with kubectl
```

---

## Manual Testing

### Deploy Sidecar Only
```bash
kubectl apply -f deployment/kubernetes/test/test-deployment.yaml -n confluent-operator

# Wait for ready
kubectl wait --for=condition=available --timeout=120s \
    deployment/kafka-sidecar-test -n confluent-operator
```

### Run In-Cluster Test Job
```bash
# Build test client image
docker build -f deployment/docker/Dockerfile.test-client \
    -t kafka-sidecar-test-client:latest .

# Load into cluster (Rancher Desktop)
docker save kafka-sidecar-test-client:latest | nerdctl -n k8s.io load

# Run test
kubectl apply -f deployment/kubernetes/test/test-job.yaml -n confluent-operator

# Watch logs
kubectl logs -f job/kafka-sidecar-test-job -n confluent-operator
```

### Manual Testing from test-client Container
```bash
# Get pod name
POD=$(kubectl get pods -n confluent-operator -l app=kafka-sidecar-test -o jsonpath='{.items[0].metadata.name}')

# Exec into test-client container
kubectl exec -it -n confluent-operator $POD -c test-client -- sh

# Inside container, install tools
apk add --no-cache curl netcat-openbsd

# Test TCP connection
nc -zv localhost 7000

# Test metrics endpoint
curl http://localhost:9092/health
```

---

## Cleanup

### Clean Test Job Only (Keep Sidecar)
```bash
kubectl delete job kafka-sidecar-test-job -n confluent-operator
```

### Clean Everything
```bash
kubectl delete -f deployment/kubernetes/test/test-deployment.yaml -n confluent-operator
kubectl delete job kafka-sidecar-test-job -n confluent-operator
```

---

## Troubleshooting

### Job Failed
```bash
# Get job status
kubectl get job kafka-sidecar-test-job -n confluent-operator

# View job events
kubectl describe job kafka-sidecar-test-job -n confluent-operator

# View pod logs
POD=$(kubectl get pods -n confluent-operator -l app=kafka-sidecar-test-job -o jsonpath='{.items[0].metadata.name}')
kubectl logs -n confluent-operator $POD
```

### Image Pull Errors
```bash
# Verify images are loaded (Rancher Desktop)
nerdctl -n k8s.io images | grep kafka-sidecar

# If missing, load them
docker save kafka-sidecar-kotlin-native-tcp:latest | nerdctl -n k8s.io load
docker save kafka-sidecar-test-client:latest | nerdctl -n k8s.io load
```

### Service DNS Not Resolving
```bash
# Check service exists
kubectl get svc kafka-sidecar-test -n confluent-operator

# Test DNS from job pod
kubectl exec -it $JOB_POD -n confluent-operator -- nslookup kafka-sidecar-test
```

### Connection Refused
```bash
# Check sidecar is listening
kubectl exec -it $POD -n confluent-operator -c kafka-sidecar -- netstat -tln | grep 7000

# Check sidecar logs
kubectl logs -n confluent-operator -l app=kafka-sidecar-test -c kafka-sidecar
```
