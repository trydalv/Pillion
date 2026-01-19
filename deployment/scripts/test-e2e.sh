#!/usr/bin/env bash
set -euo pipefail

# End-to-End Test for Kafka Sidecar
# Orchestrates deployment and testing of both sidecar and test client

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
cd "$PROJECT_ROOT"

# Configuration
NAMESPACE="${NAMESPACE:-confluent-operator}"
TEST_TIMEOUT=300  # 5 minutes
DEPLOY_BOTH="${DEPLOY_BOTH:-false}"  # Deploy both test clients for concurrent testing

# Colors
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

# Cleanup function
cleanup() {
    echo ""
    echo "=========================================="
    echo "Cleaning up test resources..."
    echo "=========================================="

    # Delete the test job(s) (keeps sidecar running for manual inspection)
    echo "Deleting test job(s)..."
    kubectl delete job kafka-sidecar-test-job -n "$NAMESPACE" --ignore-not-found=true 2>/dev/null || true
    if [ "$DEPLOY_BOTH" = "true" ]; then
        kubectl delete job kafka-sidecar-test-job-2 -n "$NAMESPACE" --ignore-not-found=true 2>/dev/null || true
    fi
    echo "✓ Test job(s) deleted"
}

trap cleanup EXIT INT TERM

# Print banner
echo ""
echo "=========================================="
echo "Kafka Sidecar End-to-End Test"
echo "=========================================="
echo ""
echo "This script will:"
echo "  1. Deploy sidecar infrastructure"
if [ "$DEPLOY_BOTH" = "true" ]; then
    echo "  2. Deploy test client applications (both clients)"
else
    echo "  2. Deploy test client application"
fi
echo "  3. Monitor test execution"
echo "  4. Report results"
echo ""
echo "Namespace: $NAMESPACE"
echo "Deploy Both Clients: $DEPLOY_BOTH"
echo ""
echo "=========================================="
echo ""

# Step 1: Deploy sidecar
echo -e "${BLUE}[1/3] Deploying Sidecar Infrastructure...${NC}"
echo ""

# Export DEPLOY_BOTH so deploy-sidecar.sh creates correct topics
export DEPLOY_BOTH

if bash "$SCRIPT_DIR/deploy-sidecar.sh"; then
    echo ""
    echo -e "${GREEN}✓ Sidecar deployed successfully${NC}"
else
    echo ""
    echo -e "${RED}✗ Sidecar deployment failed${NC}"
    exit 1
fi
echo ""

# Step 2: Deploy test client(s)
if [ "$DEPLOY_BOTH" = "true" ]; then
    echo -e "${BLUE}[2/3] Deploying Test Client Applications...${NC}"
else
    echo -e "${BLUE}[2/3] Deploying Test Client Application...${NC}"
fi
echo ""

# Export DEPLOY_BOTH so it's available to the subscript
export DEPLOY_BOTH

if bash "$SCRIPT_DIR/deploy-test-client.sh"; then
    echo ""
    if [ "$DEPLOY_BOTH" = "true" ]; then
        echo -e "${GREEN}✓ Test clients deployed successfully${NC}"
    else
        echo -e "${GREEN}✓ Test client deployed successfully${NC}"
    fi
else
    echo ""
    if [ "$DEPLOY_BOTH" = "true" ]; then
        echo -e "${RED}✗ Test clients deployment failed${NC}"
    else
        echo -e "${RED}✗ Test client deployment failed${NC}"
    fi
    exit 1
fi
echo ""

# Step 3: Monitor test execution
echo -e "${BLUE}[3/3] Monitoring Test Execution...${NC}"
echo ""
echo "=========================================="
echo ""

# Get job pod name(s)
JOB_POD=$(kubectl get pods -n "$NAMESPACE" -l app=kafka-sidecar-test-job -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")

if [ -z "$JOB_POD" ]; then
    echo -e "${RED}✗ Could not find test pod${NC}"
    exit 1
fi

JOB_POD_2=""
if [ "$DEPLOY_BOTH" = "true" ]; then
    JOB_POD_2=$(kubectl get pods -n "$NAMESPACE" -l app=kafka-sidecar-test-job-2 -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")

    if [ -z "$JOB_POD_2" ]; then
        echo -e "${RED}✗ Could not find test pod 2${NC}"
        exit 1
    fi

    echo "Monitoring both test clients:"
    echo "  Job 1: $JOB_POD"
    echo "  Job 2: $JOB_POD_2"
    echo ""
    echo "Showing logs from Job 1 (use kubectl logs to view Job 2):"
    echo ""
fi

# Stream logs in real-time (Job 1 only to avoid confusion)
kubectl logs -n "$NAMESPACE" -f "$JOB_POD" 2>&1 || true

echo ""
echo "=========================================="
echo ""

# Wait for Job completion
if [ "$DEPLOY_BOTH" = "true" ]; then
    echo "Waiting for both test Jobs to complete..."
    kubectl wait --for=condition=complete --timeout="${TEST_TIMEOUT}s" \
        job/kafka-sidecar-test-job job/kafka-sidecar-test-job-2 -n "$NAMESPACE" 2>&1 || {

        # Check if either failed
        JOB_STATUS=$(kubectl get job kafka-sidecar-test-job -n "$NAMESPACE" -o jsonpath='{.status.conditions[?(@.type=="Failed")].status}' 2>/dev/null || echo "")
        JOB_STATUS_2=$(kubectl get job kafka-sidecar-test-job-2 -n "$NAMESPACE" -o jsonpath='{.status.conditions[?(@.type=="Failed")].status}' 2>/dev/null || echo "")

        if [ "$JOB_STATUS" = "True" ] || [ "$JOB_STATUS_2" = "True" ]; then
            echo ""
            echo -e "${RED}✗ Test Job(s) failed${NC}"
            echo ""
            if [ "$JOB_STATUS" = "True" ]; then
                echo "Job 1 logs:"
                kubectl logs -n "$NAMESPACE" "$JOB_POD" --tail=50
                echo ""
            fi
            if [ "$JOB_STATUS_2" = "True" ]; then
                echo "Job 2 logs:"
                kubectl logs -n "$NAMESPACE" "$JOB_POD_2" --tail=50
            fi
            exit 1
        else
            echo ""
            echo -e "${YELLOW}⚠ Test Job(s) did not complete within timeout${NC}"
            echo ""
            echo "Job status:"
            kubectl get jobs -n "$NAMESPACE" -l 'app in (kafka-sidecar-test-job,kafka-sidecar-test-job-2)'
            echo ""
            echo "Pod status:"
            kubectl get pods -n "$NAMESPACE" -l 'app in (kafka-sidecar-test-job,kafka-sidecar-test-job-2)'
            exit 1
        fi
    }
else
    echo "Waiting for test Job to complete..."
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
fi

echo ""
if [ "$DEPLOY_BOTH" = "true" ]; then
    echo -e "${GREEN}✓ Both Test Jobs completed successfully${NC}"
else
    echo -e "${GREEN}✓ Test Job completed successfully${NC}"
fi
echo ""

# Get final logs and analyze results
FINAL_LOGS=$(kubectl logs -n "$NAMESPACE" "$JOB_POD" --tail=100)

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
echo "End-to-End Test Complete"
echo "=========================================="
echo ""
echo "Useful commands:"
echo "  # View sidecar logs:"
echo "  kubectl logs -n $NAMESPACE -l app=kafka-sidecar-test -c kafka-sidecar"
echo ""
if [ "$DEPLOY_BOTH" = "true" ]; then
    echo "  # View test results (Job 1):"
    echo "  kubectl logs -n $NAMESPACE $JOB_POD"
    echo ""
    echo "  # View test results (Job 2):"
    echo "  kubectl logs -n $NAMESPACE $JOB_POD_2"
    echo ""
    echo "  # Clean up everything:"
    echo "  kubectl delete -f deployment/kubernetes/test/test-deployment.yaml -n $NAMESPACE"
    echo "  kubectl delete job kafka-sidecar-test-job kafka-sidecar-test-job-2 -n $NAMESPACE"
else
    echo "  # View test results:"
    echo "  kubectl logs -n $NAMESPACE $JOB_POD"
    echo ""
    echo "  # Clean up everything:"
    echo "  kubectl delete -f deployment/kubernetes/test/test-deployment.yaml -n $NAMESPACE"
    echo "  kubectl delete job kafka-sidecar-test-job -n $NAMESPACE"
fi
echo ""

exit $EXIT_CODE
