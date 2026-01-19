# Kafka Sidecar Testing

This directory contains test deployments for the Kafka sidecar in Kubernetes.

## Test Architecture

**Production scenario:** Both sidecar and test client running in K8s

```
K8s Job (test client) → K8s Service → K8s Pod (sidecar) → Kafka
```

**Benefits:**
- ✅ True production scenario
- ✅ Tests Kubernetes Service DNS resolution
- ✅ Tests pod-to-pod networking
- ✅ No port-forward needed
- ✅ Perfect for CI/CD pipelines
- ✅ Separate infrastructure and application concerns

---

## Quick Start

### Full End-to-End Test (Recommended)
```bash
# One command - deploys sidecar, deploys test client, monitors execution
./deployment/scripts/test-e2e.sh

# Expected: ~7-12 minutes total (builds 2 images)
# Result: Full test output with success/failure report
```

### Multi-Client Concurrent Test
```bash
# Test with multiple clients connecting to the same sidecar
DEPLOY_BOTH=true ./deployment/scripts/test-e2e.sh

# Expected: ~7-12 minutes total (builds 2 images, deploys 2 clients)
# Result: Both clients running concurrently against single sidecar
# Tests: Concurrent connections, message ordering, resource handling
```

### Deploy Components Separately

**1. Deploy Sidecar (Infrastructure/Platform Team):**
```bash
# Deploy sidecar infrastructure
./deployment/scripts/deploy-sidecar.sh

# Expected: ~5-7 minutes
# Result: Sidecar running at kafka-sidecar-test:7000
```

**2. Deploy Test Application (Application Team):**
```bash
# Deploy single test client application (assumes sidecar exists)
./deployment/scripts/deploy-test-client.sh

# Expected: ~2-3 minutes
# Result: Test client Job created and running

# View logs
kubectl logs -f -n confluent-operator -l app=kafka-sidecar-test-job
```

**2b. Deploy Multiple Test Clients (Load Testing):**
```bash
# Deploy both test clients for concurrent testing (assumes sidecar exists)
DEPLOY_BOTH=true ./deployment/scripts/deploy-test-client.sh

# Expected: ~2-3 minutes
# Result: Two test client Jobs created and running concurrently

# View logs for both
kubectl logs -f -n confluent-operator -l app=kafka-sidecar-test-job
kubectl logs -f -n confluent-operator -l app=kafka-sidecar-test-job-2
```

---

## Files in This Directory

### test-deployment.yaml
All-in-one sidecar deployment with:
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

### test-job-2.yaml
Second Kubernetes Job for concurrent multi-client testing.

- Identical configuration to test-job.yaml but with unique labels (`app=kafka-sidecar-test-job-2`)
- Connects to same sidecar service: `kafka-sidecar-test:7000`
- Used for testing concurrent connections and load handling
- Auto-cleanup after 1 hour (TTL)

---

## Deployment Scripts

Located in `deployment/scripts/`:

| Script | Purpose | Duration | Team |
|--------|---------|----------|------|
| **test-e2e.sh** | Full E2E test (sidecar + app + monitoring) | ~7-12 min | Testing/CI |
| **deploy-sidecar.sh** | Deploy sidecar infrastructure only | ~5-7 min | Platform |
| **deploy-test-client.sh** | Deploy test application only | ~2-3 min | Application |

**Multi-Client Testing:**
Set `DEPLOY_BOTH=true` to deploy both test clients for concurrent testing:
- Tests concurrent connections to the same sidecar
- Validates message ordering and resource handling
- Useful for load testing and verifying concurrent behavior
- Example: `DEPLOY_BOTH=true ./deployment/scripts/test-e2e.sh`

---

## Manual Testing

### Deploy Sidecar Only
```bash
kubectl apply -f deployment/kubernetes/test/test-deployment.yaml -n confluent-operator

# Wait for ready
kubectl wait --for=condition=available --timeout=120s \
    deployment/kafka-sidecar-test -n confluent-operator
```

### Deploy Test Job Only (Assumes Sidecar Exists)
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

### Deploy Both Test Jobs (Multi-Client Testing)
```bash
# Deploy first test client
kubectl apply -f deployment/kubernetes/test/test-job.yaml -n confluent-operator

# Deploy second test client
kubectl apply -f deployment/kubernetes/test/test-job-2.yaml -n confluent-operator

# Watch logs from both
kubectl logs -f job/kafka-sidecar-test-job -n confluent-operator &
kubectl logs -f job/kafka-sidecar-test-job-2 -n confluent-operator &

# Check status of both
kubectl get jobs -n confluent-operator -l 'app in (kafka-sidecar-test-job,kafka-sidecar-test-job-2)'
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
# Delete single job
kubectl delete job kafka-sidecar-test-job -n confluent-operator

# Delete both jobs (if running multi-client test)
kubectl delete job kafka-sidecar-test-job kafka-sidecar-test-job-2 -n confluent-operator
```

### Clean Everything
```bash
# Delete sidecar and single job
kubectl delete -f deployment/kubernetes/test/test-deployment.yaml -n confluent-operator
kubectl delete job kafka-sidecar-test-job -n confluent-operator

# Delete sidecar and both jobs
kubectl delete -f deployment/kubernetes/test/test-deployment.yaml -n confluent-operator
kubectl delete job kafka-sidecar-test-job kafka-sidecar-test-job-2 -n confluent-operator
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

### Sidecar Not Ready
```bash
# Check sidecar deployment
kubectl get deployment kafka-sidecar-test -n confluent-operator

# Check sidecar pods
kubectl get pods -n confluent-operator -l app=kafka-sidecar-test

# View sidecar logs
kubectl logs -n confluent-operator -l app=kafka-sidecar-test -c kafka-sidecar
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
POD=$(kubectl get pods -n confluent-operator -l app=kafka-sidecar-test-job -o jsonpath='{.items[0].metadata.name}')
kubectl exec -it -n confluent-operator $POD -- nslookup kafka-sidecar-test
```

### Connection Refused
```bash
# Check sidecar is listening
kubectl exec -it -n confluent-operator $POD -c kafka-sidecar -- netstat -tln | grep 7000

# Check sidecar logs
kubectl logs -n confluent-operator -l app=kafka-sidecar-test -c kafka-sidecar
```

---

## CI/CD Integration

### Example GitLab CI
```yaml
test:
  script:
    - ./deployment/scripts/test-e2e.sh
  timeout: 15m
```

### Example GitHub Actions
```yaml
- name: Run E2E Tests
  run: ./deployment/scripts/test-e2e.sh
  timeout-minutes: 15
```
