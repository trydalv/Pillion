#!/bin/bash
# Verification script for sidecar-only localhost binding
# This script verifies that the Kafka sidecar is ONLY accessible via localhost

set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo "==========================================="
echo "Kafka Sidecar Localhost Verification"
echo "==========================================="
echo ""

# Check if kubectl is available
if ! command -v kubectl &> /dev/null; then
    echo -e "${RED}❌ kubectl not found. Please install kubectl.${NC}"
    exit 1
fi

# Get pod selector (default or from argument)
POD_SELECTOR=${1:-"app=example-app"}
echo "Using pod selector: $POD_SELECTOR"
echo ""

# Get pod name
POD=$(kubectl get pods -l "$POD_SELECTOR" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null)

if [ -z "$POD" ]; then
    echo -e "${RED}❌ No pod found with selector: $POD_SELECTOR${NC}"
    echo "Usage: $0 [pod-selector]"
    echo "Example: $0 \"app=my-app\""
    exit 1
fi

echo -e "${GREEN}✓ Found pod: $POD${NC}"
echo ""

# Check pod has both containers
CONTAINERS=$(kubectl get pod "$POD" -o jsonpath='{.spec.containers[*].name}')
if [[ ! "$CONTAINERS" =~ "kafka-sidecar" ]]; then
    echo -e "${RED}❌ Pod does not have kafka-sidecar container${NC}"
    echo "Containers: $CONTAINERS"
    exit 1
fi
echo -e "${GREEN}✓ Pod has kafka-sidecar container${NC}"
echo ""

# Test 1: Verify sidecar is listening on 127.0.0.1 ONLY
echo "Test 1: Checking sidecar listening address..."
LISTEN_ADDR=$(kubectl exec "$POD" -c kafka-sidecar -- netstat -tlnp 2>/dev/null | grep :7000 || true)

if [ -z "$LISTEN_ADDR" ]; then
    # Try with ss command if netstat not available
    LISTEN_ADDR=$(kubectl exec "$POD" -c kafka-sidecar -- ss -tlnp 2>/dev/null | grep :7000 || true)
fi

if [[ "$LISTEN_ADDR" =~ "127.0.0.1:7000" ]] || [[ "$LISTEN_ADDR" =~ "localhost:7000" ]]; then
    echo -e "${GREEN}✓ Sidecar is listening on localhost:7000 (CORRECT)${NC}"
elif [[ "$LISTEN_ADDR" =~ "0.0.0.0:7000" ]] || [[ "$LISTEN_ADDR" =~ ":::7000" ]]; then
    echo -e "${RED}❌ SECURITY ISSUE: Sidecar is listening on 0.0.0.0:7000 or :::7000${NC}"
    echo -e "${RED}   This exposes the sidecar to the network!${NC}"
    echo -e "${YELLOW}   Fix: Set GRPC_HOST=127.0.0.1 in sidecar container env${NC}"
    echo ""
    echo "Current binding:"
    echo "$LISTEN_ADDR"
    exit 1
else
    echo -e "${YELLOW}⚠ Could not determine listening address${NC}"
    echo "Output: $LISTEN_ADDR"
fi
echo ""

# Test 2: Test connectivity from app container
echo "Test 2: Testing connectivity from app container..."
if kubectl exec "$POD" -c app -- nc -zv 127.0.0.1 7000 2>&1 | grep -q "succeeded\|open"; then
    echo -e "${GREEN}✓ App can reach sidecar on localhost${NC}"
else
    echo -e "${RED}❌ App cannot reach sidecar on localhost${NC}"
    echo -e "${YELLOW}   Check if sidecar is running and listening on port 7000${NC}"
fi
echo ""

# Test 3: Test gRPC health check
echo "Test 3: Testing gRPC health endpoint..."
if command -v grpcurl &> /dev/null; then
    # Port-forward to test
    kubectl port-forward "$POD" 7000:7000 &
    PF_PID=$!
    sleep 2

    if grpcurl -plaintext localhost:7000 grpc.health.v1.Health/Check 2>/dev/null; then
        echo -e "${GREEN}✓ gRPC health check succeeded${NC}"
    else
        echo -e "${YELLOW}⚠ gRPC health check failed (may not be implemented)${NC}"
    fi

    kill $PF_PID 2>/dev/null || true
else
    echo -e "${YELLOW}⚠ grpcurl not installed, skipping gRPC test${NC}"
    echo "  Install: brew install grpcurl  (macOS)"
    echo "  Install: go install github.com/fullstorydev/grpcurl/cmd/grpcurl@latest"
fi
echo ""

# Test 4: Verify Service does NOT expose port 7000
echo "Test 4: Checking Kubernetes Service..."
SVC_NAME=$(kubectl get svc -l "$POD_SELECTOR" -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")

if [ -n "$SVC_NAME" ]; then
    SVC_PORTS=$(kubectl get svc "$SVC_NAME" -o jsonpath='{.spec.ports[*].port}')
    if [[ "$SVC_PORTS" =~ "7000" ]]; then
        echo -e "${RED}❌ SECURITY ISSUE: Service '$SVC_NAME' exposes port 7000!${NC}"
        echo -e "${YELLOW}   Fix: Remove port 7000 from Service spec${NC}"
        kubectl get svc "$SVC_NAME" -o yaml | grep -A5 "ports:"
        exit 1
    else
        echo -e "${GREEN}✓ Service '$SVC_NAME' does not expose sidecar port (CORRECT)${NC}"
        echo "  Exposed ports: $SVC_PORTS"
    fi
else
    echo -e "${YELLOW}⚠ No Service found for pod selector${NC}"
fi
echo ""

# Test 5: Get pod IP and verify external access is blocked
echo "Test 5: Verifying external access is blocked..."
POD_IP=$(kubectl get pod "$POD" -o jsonpath='{.status.podIP}')
echo "Pod IP: $POD_IP"

# Try to reach sidecar from outside the pod (should fail)
TEST_POD="sidecar-test-$$"
kubectl run "$TEST_POD" --rm -i --restart=Never --image=busybox:latest -- \
    timeout 3 nc -zv "$POD_IP" 7000 2>&1 | grep -q "refused\|timeout" && \
    echo -e "${GREEN}✓ External access to sidecar is blocked (CORRECT)${NC}" || \
    echo -e "${RED}❌ External access to sidecar is possible (SECURITY ISSUE)${NC}"

echo ""

# Test 6: Check sidecar environment variables
echo "Test 6: Checking sidecar configuration..."
GRPC_HOST=$(kubectl exec "$POD" -c kafka-sidecar -- printenv GRPC_HOST 2>/dev/null || echo "not set")
GRPC_PORT=$(kubectl exec "$POD" -c kafka-sidecar -- printenv GRPC_PORT 2>/dev/null || echo "not set")

echo "GRPC_HOST: $GRPC_HOST"
echo "GRPC_PORT: $GRPC_PORT"

if [ "$GRPC_HOST" = "127.0.0.1" ]; then
    echo -e "${GREEN}✓ GRPC_HOST is set to 127.0.0.1 (CORRECT)${NC}"
elif [ "$GRPC_HOST" = "0.0.0.0" ]; then
    echo -e "${RED}❌ GRPC_HOST is set to 0.0.0.0 (SECURITY ISSUE)${NC}"
    echo -e "${YELLOW}   Fix: Set GRPC_HOST=127.0.0.1 in deployment${NC}"
else
    echo -e "${YELLOW}⚠ GRPC_HOST is '$GRPC_HOST' (verify this is correct)${NC}"
fi
echo ""

# Test 7: Check sidecar logs for binding confirmation
echo "Test 7: Checking sidecar logs..."
LOGS=$(kubectl logs "$POD" -c kafka-sidecar --tail=20 2>/dev/null || echo "")

if [[ "$LOGS" =~ "127.0.0.1" ]] || [[ "$LOGS" =~ "localhost" ]]; then
    echo -e "${GREEN}✓ Sidecar logs indicate localhost binding${NC}"
elif [[ "$LOGS" =~ "0.0.0.0" ]]; then
    echo -e "${RED}❌ Sidecar logs indicate binding to 0.0.0.0${NC}"
    echo ""
    echo "Recent logs:"
    echo "$LOGS" | grep -i "binding\|listening\|started" || echo "$LOGS" | tail -5
else
    echo -e "${YELLOW}⚠ Could not confirm binding from logs${NC}"
fi
echo ""

# Summary
echo "==========================================="
echo "Summary"
echo "==========================================="
echo ""
echo "Pod: $POD"
echo "Pod IP: $POD_IP"
echo "Sidecar listening: Check results above"
echo ""
echo "Expected configuration:"
echo "  ✓ Sidecar listens on 127.0.0.1:7000"
echo "  ✓ App connects to 127.0.0.1:7000"
echo "  ✓ Service does NOT expose port 7000"
echo "  ✓ External access is blocked"
echo ""
echo "If any tests failed, review the output above"
echo "and update your deployment configuration."
echo ""
