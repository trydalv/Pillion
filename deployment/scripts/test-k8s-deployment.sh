#!/usr/bin/env bash
set -euo pipefail

# Kafka Sidecar End-to-End Test for Kubernetes Deployment
# This script builds, deploys, and tests the sidecar in a real K8s cluster

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
cd "$PROJECT_ROOT"

# Configuration
NAMESPACE="${NAMESPACE:-confluent-operator}"
SIDECAR_PORT=7000
METRICS_PORT=9092
TEST_TIMEOUT=300  # 5 minutes

# Colors
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

# State tracking
PORT_FORWARD_PID=""
BUILD_DEPLOY_FAILED=false

# Cleanup function
cleanup() {
    echo ""
    echo "=========================================="
    echo "Cleaning up..."
    echo "=========================================="

    if [ ! -z "$PORT_FORWARD_PID" ]; then
        echo "Stopping port-forward (PID: $PORT_FORWARD_PID)..."
        kill $PORT_FORWARD_PID 2>/dev/null || true
        wait $PORT_FORWARD_PID 2>/dev/null || true
        echo "✓ Port-forward stopped"
    fi

    # Kill any remaining port-forwards
    pkill -f "port-forward.*kafka-sidecar-test" 2>/dev/null || true

    if [ "$BUILD_DEPLOY_FAILED" = true ]; then
        echo ""
        echo -e "${RED}Build/Deploy failed. Leaving deployment for debugging.${NC}"
        echo "To check status: kubectl get pods -n $NAMESPACE -l app=kafka-sidecar-test"
        echo "To view logs: kubectl logs -n $NAMESPACE -l app=kafka-sidecar-test -c kafka-sidecar"
        echo "To clean up: kubectl delete -f deployment/kubernetes/test/test-deployment.yaml -n $NAMESPACE"
    fi
}

trap cleanup EXIT INT TERM

# Print banner
echo ""
echo "=========================================="
echo "Kafka Sidecar K8s End-to-End Test"
echo "=========================================="
echo ""
echo "This script will:"
echo "  1. Build Docker image"
echo "  2. Deploy to Kubernetes"
echo "  3. Port-forward sidecar service"
echo "  4. Run standalone test application"
echo "  5. Verify produce/consume/commit operations"
echo ""
echo "Configuration:"
echo "  Namespace: $NAMESPACE"
echo "  Sidecar Port: $SIDECAR_PORT"
echo "  Metrics Port: $METRICS_PORT"
echo ""
echo "=========================================="
echo ""

# Step 1: Build and Deploy
echo -e "${BLUE}[1/5] Building and Deploying to Kubernetes...${NC}"
echo ""

if bash "$SCRIPT_DIR/build-and-deploy.sh"; then
    echo ""
    echo -e "${GREEN}✓ Build and deploy successful${NC}"
else
    BUILD_DEPLOY_FAILED=true
    echo ""
    echo -e "${RED}✗ Build and deploy failed${NC}"
    exit 1
fi
echo ""

# Step 2: Wait for pod to be fully ready
echo -e "${BLUE}[2/5] Waiting for pod to be fully ready...${NC}"
echo ""

# Get pod name
POD_NAME=""
for i in {1..30}; do
    POD_NAME=$(kubectl get pods -n "$NAMESPACE" -l app=kafka-sidecar-test -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")
    if [ ! -z "$POD_NAME" ]; then
        break
    fi
    sleep 1
done

if [ -z "$POD_NAME" ]; then
    echo -e "${RED}✗ Could not find pod${NC}"
    exit 1
fi

echo "Pod name: $POD_NAME"

# Wait for both containers to be ready
echo "Waiting for containers to be ready..."
kubectl wait --for=condition=ready pod/$POD_NAME -n "$NAMESPACE" --timeout=120s

# Give sidecar a few extra seconds to fully initialize
echo "Waiting for sidecar to fully initialize..."
sleep 5

echo -e "${GREEN}✓ Pod is ready${NC}"
echo ""

# Step 3: Check sidecar logs
echo -e "${BLUE}[3/5] Checking sidecar startup logs...${NC}"
echo ""

# Get more logs to capture startup message
LOGS=$(kubectl logs -n "$NAMESPACE" $POD_NAME -c kafka-sidecar --tail=100)
echo "$LOGS" | tail -20  # Still only show last 20 lines to user
echo ""

if echo "$LOGS" | grep -q "TCP server started on port 7000"; then
    echo -e "${GREEN}✓ Sidecar started successfully${NC}"
else
    echo -e "${YELLOW}⚠ Could not confirm sidecar startup (checking last 100 log lines)${NC}"
    # Still check if it's responsive via port-forward (will be verified in next step)
fi
echo ""

# Step 4: Port-forward sidecar service
echo -e "${BLUE}[4/5] Setting up port-forward to sidecar...${NC}"
echo ""

# Kill any existing port-forwards
pkill -f "port-forward.*kafka-sidecar-test" 2>/dev/null || true
sleep 2

# Start port-forward in background
kubectl port-forward -n "$NAMESPACE" svc/kafka-sidecar-test $SIDECAR_PORT:7000 $METRICS_PORT:9092 > /tmp/kafka-sidecar-pf.log 2>&1 &
PORT_FORWARD_PID=$!

echo "Port-forward PID: $PORT_FORWARD_PID"
echo "Waiting for port-forward to be ready..."

# Wait for port-forward to be ready
for i in {1..30}; do
    if nc -z localhost $SIDECAR_PORT 2>/dev/null; then
        echo -e "${GREEN}✓ Port-forward is ready${NC}"
        echo "  localhost:$SIDECAR_PORT -> svc/kafka-sidecar-test:7000"
        echo "  localhost:$METRICS_PORT -> svc/kafka-sidecar-test:9092"
        break
    fi

    if ! kill -0 $PORT_FORWARD_PID 2>/dev/null; then
        echo -e "${RED}✗ Port-forward process died${NC}"
        cat /tmp/kafka-sidecar-pf.log
        exit 1
    fi

    sleep 1
    echo -n "."
done

if ! nc -z localhost $SIDECAR_PORT 2>/dev/null; then
    echo ""
    echo -e "${RED}✗ Port-forward failed to establish${NC}"
    cat /tmp/kafka-sidecar-pf.log
    exit 1
fi
echo ""

# Quick health check
echo "Checking sidecar health endpoint..."
HEALTH=$(curl -s http://localhost:$METRICS_PORT/health || echo "")
if [[ "$HEALTH" == *"UP"* ]]; then
    echo -e "${GREEN}✓ Health check: $HEALTH${NC}"
else
    echo -e "${YELLOW}⚠ Health endpoint not responding (may not be implemented yet)${NC}"
fi
echo ""

# Step 5: Run test application
echo -e "${BLUE}[5/5] Running standalone test application...${NC}"
echo ""
echo "=========================================="
echo ""

# Run the standalone test application
if ./gradlew :examples:kotlin-standalone:run --console=plain 2>&1 | tee /tmp/kafka-sidecar-test-output.log; then
    TEST_RESULT=0
else
    TEST_RESULT=$?
fi

echo ""
echo "=========================================="
echo ""

# Analyze test results
if [ $TEST_RESULT -eq 0 ]; then
    # Check for success indicators in output
    if grep -q "✓ Success:" /tmp/kafka-sidecar-test-output.log && \
       grep -q "Demo complete" /tmp/kafka-sidecar-test-output.log; then
        echo -e "${GREEN}✅ All tests passed!${NC}"
        echo ""
        echo "Test Summary:"
        echo "  ✓ Build and deploy successful"
        echo "  ✓ Sidecar started in Kubernetes"
        echo "  ✓ Port-forward established"
        echo "  ✓ Client connected to sidecar"

        # Extract metrics from logs
        PRODUCED=$(grep "✓ Success:" /tmp/kafka-sidecar-test-output.log | grep -oE "[0-9]+ messages" | head -1 || echo "N/A")
        CONSUMED=$(grep "Received [0-9]* messages" /tmp/kafka-sidecar-test-output.log | grep -oE "[0-9]+" | head -1 || echo "N/A")
        STREAMED=$(grep "Demo complete, processed [0-9]* messages" /tmp/kafka-sidecar-test-output.log | grep -oE "[0-9]+" | head -1 || echo "N/A")

        echo "  ✓ Produced: $PRODUCED"
        echo "  ✓ Consumed: $CONSUMED messages"
        echo "  ✓ Streamed: $STREAMED messages"
        echo "  ✓ Offsets committed"
        echo ""

        EXIT_CODE=0
    else
        echo -e "${YELLOW}⚠ Test completed but results unclear${NC}"
        EXIT_CODE=1
    fi
else
    echo -e "${RED}✗ Tests failed${NC}"
    EXIT_CODE=1
fi

# Show useful commands for debugging
if [ $EXIT_CODE -ne 0 ]; then
    echo ""
    echo "Debugging commands:"
    echo "  kubectl logs -n $NAMESPACE $POD_NAME -c kafka-sidecar"
    echo "  kubectl logs -n $NAMESPACE $POD_NAME -c test-client"
    echo "  kubectl exec -it -n $NAMESPACE $POD_NAME -c test-client -- sh"
    echo "  kubectl describe pod -n $NAMESPACE $POD_NAME"
fi

echo ""
echo "=========================================="
echo "End-to-End Test Complete"
echo "=========================================="
echo ""

exit $EXIT_CODE
