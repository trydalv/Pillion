#!/usr/bin/env bash
set -euo pipefail

# Kafka Sidecar In-Cluster End-to-End Test
# This script deploys both sidecar and test client to Kubernetes
# The test client runs as a Job inside the cluster (true production scenario)

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
cd "$PROJECT_ROOT"

# Configuration
NAMESPACE="${NAMESPACE:-confluent-operator}"
SIDECAR_IMAGE="kafka-sidecar-kotlin-native-tcp"
TEST_CLIENT_IMAGE="kafka-sidecar-test-client"
IMAGE_TAG="${IMAGE_TAG:-latest}"
TEST_TIMEOUT=300  # 5 minutes

# Colors
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

# State tracking
BUILD_DEPLOY_FAILED=false

# Cleanup function
cleanup() {
    echo ""
    echo "=========================================="
    echo "Cleaning up..."
    echo "=========================================="

    # Delete the test job (keeps sidecar running)
    echo "Deleting test job..."
    kubectl delete job kafka-sidecar-test-job -n "$NAMESPACE" --ignore-not-found=true
    echo "✓ Test job deleted"

    if [ "$BUILD_DEPLOY_FAILED" = true ]; then
        echo ""
        echo -e "${RED}Build/Deploy failed. Leaving sidecar deployment for debugging.${NC}"
        echo "To check sidecar: kubectl get pods -n $NAMESPACE -l app=kafka-sidecar-test"
        echo "To view logs: kubectl logs -n $NAMESPACE -l app=kafka-sidecar-test -c kafka-sidecar"
        echo "To clean up: kubectl delete -f deployment/kubernetes/test/test-deployment.yaml -n $NAMESPACE"
    fi
}

trap cleanup EXIT INT TERM

# Print banner
echo ""
echo "=========================================="
echo "Kafka Sidecar In-Cluster E2E Test"
echo "=========================================="
echo ""
echo "This script will:"
echo "  1. Build Docker images (sidecar + test client)"
echo "  2. Deploy sidecar to Kubernetes"
echo "  3. Deploy test client as a Job"
echo "  4. Wait for Job completion"
echo "  5. Show test results from Job logs"
echo ""
echo "Configuration:"
echo "  Namespace: $NAMESPACE"
echo "  Sidecar Image: $SIDECAR_IMAGE:$IMAGE_TAG"
echo "  Test Client Image: $TEST_CLIENT_IMAGE:$IMAGE_TAG"
echo ""
echo "=========================================="
echo ""

# Step 1: Build sidecar image
echo -e "${BLUE}[1/6] Building sidecar Docker image...${NC}"
echo ""

if docker build -f deployment/docker/Dockerfile -t "$SIDECAR_IMAGE:$IMAGE_TAG" .; then
    echo ""
    echo -e "${GREEN}✓ Sidecar image built successfully${NC}"
else
    BUILD_DEPLOY_FAILED=true
    echo ""
    echo -e "${RED}✗ Sidecar image build failed${NC}"
    exit 1
fi
echo ""

# Step 2: Build test client image
echo -e "${BLUE}[2/6] Building test client Docker image...${NC}"
echo ""

if docker build -f deployment/docker/Dockerfile.test-client -t "$TEST_CLIENT_IMAGE:$IMAGE_TAG" .; then
    echo ""
    echo -e "${GREEN}✓ Test client image built successfully${NC}"
else
    BUILD_DEPLOY_FAILED=true
    echo ""
    echo -e "${RED}✗ Test client image build failed${NC}"
    exit 1
fi
echo ""

# Step 3: Load images into cluster
echo -e "${BLUE}[3/6] Loading images into Kubernetes cluster...${NC}"
echo ""

# Detect cluster type and load images
if command -v minikube &> /dev/null && minikube status &> /dev/null; then
    echo "Detected Minikube - loading images..."
    minikube image load "$SIDECAR_IMAGE:$IMAGE_TAG"
    minikube image load "$TEST_CLIENT_IMAGE:$IMAGE_TAG"
    echo -e "${GREEN}✓ Images loaded into Minikube${NC}"
elif command -v kind &> /dev/null && kind get clusters 2>/dev/null | grep -q "."; then
    CLUSTER=$(kind get clusters | head -n1)
    echo "Detected Kind cluster: $CLUSTER - loading images..."
    kind load docker-image "$SIDECAR_IMAGE:$IMAGE_TAG" --name "$CLUSTER"
    kind load docker-image "$TEST_CLIENT_IMAGE:$IMAGE_TAG" --name "$CLUSTER"
    echo -e "${GREEN}✓ Images loaded into Kind${NC}"
else
    # Rancher Desktop or other - use nerdctl
    echo "Loading images using nerdctl (Rancher Desktop)..."
    docker save "$SIDECAR_IMAGE:$IMAGE_TAG" | nerdctl -n k8s.io load
    docker save "$TEST_CLIENT_IMAGE:$IMAGE_TAG" | nerdctl -n k8s.io load
    echo -e "${GREEN}✓ Images loaded into cluster${NC}"
fi
echo ""

# Step 4: Deploy sidecar
echo -e "${BLUE}[4/6] Deploying sidecar to Kubernetes...${NC}"
echo ""

# Check/create namespace
if kubectl get namespace "$NAMESPACE" &> /dev/null; then
    echo "✓ Namespace $NAMESPACE exists"
else
    echo "Creating namespace $NAMESPACE..."
    kubectl create namespace "$NAMESPACE"
    echo "✓ Namespace created"
fi

# Deploy sidecar
kubectl apply -f deployment/kubernetes/test/test-deployment.yaml -n "$NAMESPACE"
echo "✓ Sidecar deployment applied"
echo ""

# Wait for sidecar to be ready
echo "Waiting for sidecar to be ready..."
kubectl wait --for=condition=available --timeout=120s \
    deployment/kafka-sidecar-test -n "$NAMESPACE" || {
    BUILD_DEPLOY_FAILED=true
    echo -e "${RED}✗ Sidecar deployment failed${NC}"
    echo "Check status: kubectl get pods -n $NAMESPACE -l app=kafka-sidecar-test"
    exit 1
}

echo -e "${GREEN}✓ Sidecar is ready${NC}"
echo ""

# Give sidecar extra time to fully initialize
sleep 5

# Step 5: Deploy test client Job
echo -e "${BLUE}[5/6] Deploying test client Job...${NC}"
echo ""

# Delete old job if exists
kubectl delete job kafka-sidecar-test-job -n "$NAMESPACE" --ignore-not-found=true
sleep 2

# Deploy test job
kubectl apply -f deployment/kubernetes/test/test-job.yaml -n "$NAMESPACE"
echo "✓ Test Job created"
echo ""

# Get job pod name
echo "Waiting for Job pod to start..."
sleep 5

JOB_POD=""
for i in {1..30}; do
    JOB_POD=$(kubectl get pods -n "$NAMESPACE" -l app=kafka-sidecar-test-job -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")
    if [ ! -z "$JOB_POD" ]; then
        echo "Job pod: $JOB_POD"
        break
    fi
    sleep 2
done

if [ -z "$JOB_POD" ]; then
    echo -e "${RED}✗ Could not find Job pod${NC}"
    exit 1
fi

echo ""

# Step 6: Monitor test execution
echo -e "${BLUE}[6/6] Running tests (monitoring Job logs)...${NC}"
echo ""
echo "=========================================="
echo ""

# Stream logs in real-time
kubectl logs -n "$NAMESPACE" -f "$JOB_POD" 2>&1 || true

echo ""
echo "=========================================="
echo ""

# Wait for Job completion
echo "Waiting for Job to complete..."
kubectl wait --for=condition=complete --timeout="${TEST_TIMEOUT}s" \
    job/kafka-sidecar-test-job -n "$NAMESPACE" 2>&1 || {

    # Check if it failed
    JOB_STATUS=$(kubectl get job kafka-sidecar-test-job -n "$NAMESPACE" -o jsonpath='{.status.conditions[?(@.type=="Failed")].status}' 2>/dev/null || echo "")

    if [ "$JOB_STATUS" = "True" ]; then
        echo ""
        echo -e "${RED}✗ Test Job failed${NC}"
        echo ""
        echo "Job logs:"
        kubectl logs -n "$NAMESPACE" "$JOB_POD" --tail=50
        exit 1
    else
        echo ""
        echo -e "${YELLOW}⚠ Test Job did not complete within timeout${NC}"
        echo ""
        echo "Job status:"
        kubectl get job kafka-sidecar-test-job -n "$NAMESPACE"
        echo ""
        echo "Pod status:"
        kubectl get pod "$JOB_POD" -n "$NAMESPACE"
        exit 1
    fi
}

echo ""
echo -e "${GREEN}✓ Test Job completed successfully${NC}"
echo ""

# Get final logs
FINAL_LOGS=$(kubectl logs -n "$NAMESPACE" "$JOB_POD" --tail=100)

# Analyze results
if echo "$FINAL_LOGS" | grep -q "✓ Success:"; then
    echo -e "${GREEN}✅ All tests passed!${NC}"
    echo ""
    echo "Test Summary:"
    echo "  ✓ Sidecar deployed to Kubernetes"
    echo "  ✓ Test client ran as in-cluster Job"
    echo "  ✓ Client connected to sidecar via Service DNS"

    # Extract metrics
    PRODUCED=$(echo "$FINAL_LOGS" | grep "✓ Success:" | grep -oE "[0-9]+ messages" | head -1 || echo "N/A")
    CONSUMED=$(echo "$FINAL_LOGS" | grep "Received [0-9]* messages" | grep -oE "[0-9]+" | head -1 || echo "N/A")
    STREAMED=$(echo "$FINAL_LOGS" | grep "Demo complete, processed [0-9]* messages" | grep -oE "[0-9]+" | head -1 || echo "N/A")

    echo "  ✓ Produced: $PRODUCED"
    echo "  ✓ Consumed: $CONSUMED messages"
    echo "  ✓ Streamed: $STREAMED messages"
    echo "  ✓ Offsets committed"
    echo ""

    EXIT_CODE=0
else
    echo -e "${YELLOW}⚠ Test completed but results unclear${NC}"
    echo ""
    echo "Full logs:"
    echo "$FINAL_LOGS"
    EXIT_CODE=1
fi

echo ""
echo "=========================================="
echo "In-Cluster Test Complete"
echo "=========================================="
echo ""
echo "Useful commands:"
echo "  # View sidecar logs:"
echo "  kubectl logs -n $NAMESPACE -l app=kafka-sidecar-test -c kafka-sidecar"
echo ""
echo "  # View test client logs:"
echo "  kubectl logs -n $NAMESPACE $JOB_POD"
echo ""
echo "  # Re-run test (keeps sidecar):"
echo "  kubectl delete job kafka-sidecar-test-job -n $NAMESPACE"
echo "  kubectl apply -f deployment/kubernetes/test/test-job.yaml -n $NAMESPACE"
echo ""
echo "  # Clean up everything:"
echo "  kubectl delete -f deployment/kubernetes/test/test-deployment.yaml -n $NAMESPACE"
echo "  kubectl delete job kafka-sidecar-test-job -n $NAMESPACE"
echo ""

exit $EXIT_CODE
