#!/usr/bin/env bash
set -euo pipefail

# Deploy Kafka Sidecar Test Client Application
# This script builds and deploys the test client application as a Kubernetes Job
# Assumes the sidecar is already deployed and available

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
cd "$PROJECT_ROOT"

# Configuration
IMAGE_NAME="${IMAGE_NAME:-kafka-sidecar-test-client}"
IMAGE_TAG="${IMAGE_TAG:-latest}"
NAMESPACE="${NAMESPACE:-confluent-operator}"
SKIP_BUILD="${SKIP_BUILD:-false}"
SIDECAR_SERVICE="${SIDECAR_SERVICE:-kafka-sidecar-test}"
DEPLOY_BOTH="${DEPLOY_BOTH:-false}"  # Deploy both test clients for concurrent testing

# Colors
GREEN='\033[0;32m'
RED='\033[0;31m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

echo ""
echo "=========================================="
echo "Deploy Kafka Sidecar Test Client"
echo "=========================================="
echo ""
echo "Configuration:"
echo "  Image: $IMAGE_NAME:$IMAGE_TAG"
echo "  Namespace: $NAMESPACE"
echo "  Sidecar Service: $SIDECAR_SERVICE"
echo "  Skip Build: $SKIP_BUILD"
echo "  Deploy Both Clients: $DEPLOY_BOTH"
echo ""
echo "=========================================="
echo ""

# Step 1: Verify sidecar is running and topics exist
echo -e "${BLUE}[1/6] Verifying sidecar and topics...${NC}"
echo ""

if kubectl get service "$SIDECAR_SERVICE" -n "$NAMESPACE" &> /dev/null; then
    echo -e "${GREEN}✓ Sidecar service '$SIDECAR_SERVICE' found${NC}"
else
    echo -e "${RED}✗ Sidecar service '$SIDECAR_SERVICE' not found in namespace '$NAMESPACE'${NC}"
    echo ""
    echo "Please deploy the sidecar first:"
    echo "  ./deployment/scripts/deploy-sidecar.sh"
    exit 1
fi

# Check if sidecar deployment is ready
if kubectl get deployment kafka-sidecar-test -n "$NAMESPACE" &> /dev/null; then
    READY=$(kubectl get deployment kafka-sidecar-test -n "$NAMESPACE" -o jsonpath='{.status.readyReplicas}' 2>/dev/null || echo "0")
    if [ "$READY" -gt 0 ]; then
        echo -e "${GREEN}✓ Sidecar deployment is ready ($READY replicas)${NC}"
    else
        echo -e "${YELLOW}⚠ Sidecar deployment exists but not ready yet${NC}"
        echo "  Waiting for sidecar to be ready..."
        kubectl wait --for=condition=available --timeout=60s \
            deployment/kafka-sidecar-test -n "$NAMESPACE" || {
            echo -e "${RED}✗ Sidecar is not ready${NC}"
            exit 1
        }
        echo -e "${GREEN}✓ Sidecar is now ready${NC}"
    fi
fi

# Verify topics exist
echo ""
echo "Verifying Kafka topics..."
# Try multiple label selectors for different Kafka distributions
# Try Confluent Platform Kafka
KAFKA_POD=$(kubectl get pods -n "$NAMESPACE" -l 'platform.confluent.io/type=kafka' -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")

# Try standard app=kafka label
if [ -z "$KAFKA_POD" ]; then
    KAFKA_POD=$(kubectl get pods -n "$NAMESPACE" -l app=kafka -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")
fi

# Try Strimzi Kafka
if [ -z "$KAFKA_POD" ]; then
    KAFKA_POD=$(kubectl get pods -n "$NAMESPACE" -l 'strimzi.io/kind=Kafka' -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")
fi

if [ -z "$KAFKA_POD" ]; then
    echo -e "${YELLOW}⚠ Could not find Kafka broker pod - skipping topic verification${NC}"
    echo "  Topics may be auto-created or need manual creation"
else
    # Check orders-1 topic
    if kubectl exec -n "$NAMESPACE" "$KAFKA_POD" -- kafka-topics --bootstrap-server localhost:9092 --list 2>/dev/null | grep -q "^orders-1$"; then
        echo -e "${GREEN}✓ Topic 'orders-1' exists${NC}"
    else
        echo -e "${YELLOW}⚠ Topic 'orders-1' not found${NC}"
        echo "  Creating topic orders-1..."
        kubectl exec -n "$NAMESPACE" "$KAFKA_POD" -- kafka-topics \
            --bootstrap-server localhost:9092 \
            --create --if-not-exists \
            --topic orders-1 \
            --partitions 3 \
            --replication-factor 1 2>&1 | grep -v "already exists" || true
        echo -e "${GREEN}✓ Topic 'orders-1' created${NC}"
    fi

    # Check orders-2 topic if DEPLOY_BOTH is true
    if [ "$DEPLOY_BOTH" = "true" ]; then
        if kubectl exec -n "$NAMESPACE" "$KAFKA_POD" -- kafka-topics --bootstrap-server localhost:9092 --list 2>/dev/null | grep -q "^orders-2$"; then
            echo -e "${GREEN}✓ Topic 'orders-2' exists${NC}"
        else
            echo -e "${YELLOW}⚠ Topic 'orders-2' not found${NC}"
            echo "  Creating topic orders-2..."
            kubectl exec -n "$NAMESPACE" "$KAFKA_POD" -- kafka-topics \
                --bootstrap-server localhost:9092 \
                --create --if-not-exists \
                --topic orders-2 \
                --partitions 3 \
                --replication-factor 1 2>&1 | grep -v "already exists" || true
            echo -e "${GREEN}✓ Topic 'orders-2' created${NC}"
        fi
    fi
fi
echo ""

# Step 2: Build test client image
if [ "$SKIP_BUILD" != "true" ]; then
    echo -e "${BLUE}[2/6] Building test client Docker image...${NC}"
    echo ""

    docker build -f deployment/docker/Dockerfile.test-client -t "$IMAGE_NAME:$IMAGE_TAG" .
    echo ""
    echo -e "${GREEN}✓ Test client image built successfully${NC}"
    echo ""
else
    echo -e "${BLUE}[2/6] Skipping build (SKIP_BUILD=true)${NC}"
    echo ""
fi

# Step 3: Load image into cluster
echo -e "${BLUE}[3/6] Loading image into Kubernetes cluster...${NC}"
echo ""

if command -v minikube &> /dev/null && minikube status &> /dev/null; then
    echo "  Detected Minikube - loading image..."
    minikube image load "$IMAGE_NAME:$IMAGE_TAG"
    echo -e "${GREEN}✓ Image loaded into Minikube${NC}"
elif command -v kind &> /dev/null && kind get clusters 2>/dev/null | grep -q "."; then
    CLUSTER=$(kind get clusters | head -n1)
    echo "  Detected Kind cluster: $CLUSTER - loading image..."
    kind load docker-image "$IMAGE_NAME:$IMAGE_TAG" --name "$CLUSTER"
    echo -e "${GREEN}✓ Image loaded into Kind${NC}"
else
    echo "  Loading image using nerdctl (Rancher Desktop)..."
    docker save "$IMAGE_NAME:$IMAGE_TAG" | nerdctl -n k8s.io load
    echo -e "${GREEN}✓ Image loaded into cluster${NC}"
fi
echo ""

# Step 4: Deploy test client Job(s)
if [ "$DEPLOY_BOTH" = "true" ]; then
    echo -e "${BLUE}[4/6] Deploying test client Jobs (both clients)...${NC}"
else
    echo -e "${BLUE}[4/6] Deploying test client Job...${NC}"
fi
echo ""

# Delete old jobs if they exist
if kubectl get job kafka-sidecar-test-job -n "$NAMESPACE" &> /dev/null; then
    echo "  Deleting existing test job 1..."
    kubectl delete job kafka-sidecar-test-job -n "$NAMESPACE"
    sleep 2
fi

if [ "$DEPLOY_BOTH" = "true" ]; then
    if kubectl get job kafka-sidecar-test-job-2 -n "$NAMESPACE" &> /dev/null; then
        echo "  Deleting existing test job 2..."
        kubectl delete job kafka-sidecar-test-job-2 -n "$NAMESPACE"
        sleep 2
    fi
fi

# Deploy test job(s)
kubectl apply -f deployment/kubernetes/test/test-job.yaml -n "$NAMESPACE"
echo -e "${GREEN}✓ Test Job 1 deployed${NC}"

if [ "$DEPLOY_BOTH" = "true" ]; then
    kubectl apply -f deployment/kubernetes/test/test-job-2.yaml -n "$NAMESPACE"
    echo -e "${GREEN}✓ Test Job 2 deployed${NC}"
fi
echo ""

# Step 5: Get Job pod name(s)
if [ "$DEPLOY_BOTH" = "true" ]; then
    echo -e "${BLUE}[5/6] Waiting for Job pods to start...${NC}"
else
    echo -e "${BLUE}[5/6] Waiting for Job pod to start...${NC}"
fi
echo ""

JOB_POD=""
for i in {1..30}; do
    JOB_POD=$(kubectl get pods -n "$NAMESPACE" -l app=kafka-sidecar-test-job -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")
    if [ ! -z "$JOB_POD" ]; then
        echo "Job 1 pod: $JOB_POD"
        break
    fi
    sleep 2
done

if [ -z "$JOB_POD" ]; then
    echo -e "${RED}✗ Could not find Job 1 pod${NC}"
    exit 1
fi

JOB_POD_2=""
if [ "$DEPLOY_BOTH" = "true" ]; then
    for i in {1..30}; do
        JOB_POD_2=$(kubectl get pods -n "$NAMESPACE" -l app=kafka-sidecar-test-job-2 -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "")
        if [ ! -z "$JOB_POD_2" ]; then
            echo "Job 2 pod: $JOB_POD_2"
            break
        fi
        sleep 2
    done

    if [ -z "$JOB_POD_2" ]; then
        echo -e "${RED}✗ Could not find Job 2 pod${NC}"
        exit 1
    fi
fi

if [ "$DEPLOY_BOTH" = "true" ]; then
    echo -e "${GREEN}✓ Both Job pods started${NC}"
else
    echo -e "${GREEN}✓ Job pod started${NC}"
fi
echo ""

# Step 6: Show deployment summary
echo "=========================================="
if [ "$DEPLOY_BOTH" = "true" ]; then
    echo "Test Clients Deployed Successfully!"
else
    echo "Test Client Deployed Successfully!"
fi
echo "=========================================="
echo ""
if [ "$DEPLOY_BOTH" = "true" ]; then
    echo "Job 1: kafka-sidecar-test-job"
    echo "Pod 1: $JOB_POD"
    echo ""
    echo "Job 2: kafka-sidecar-test-job-2"
    echo "Pod 2: $JOB_POD_2"
else
    echo "Job: kafka-sidecar-test-job"
    echo "Pod: $JOB_POD"
fi
echo "Namespace: $NAMESPACE"
echo ""
echo "=========================================="
echo "Useful commands:"
echo "=========================================="
echo ""
if [ "$DEPLOY_BOTH" = "true" ]; then
    echo "# Stream logs (Job 1):"
    echo "kubectl logs -f -n $NAMESPACE $JOB_POD"
    echo ""
    echo "# Stream logs (Job 2):"
    echo "kubectl logs -f -n $NAMESPACE $JOB_POD_2"
    echo ""
    echo "# Check job status:"
    echo "kubectl get jobs -n $NAMESPACE -l 'app in (kafka-sidecar-test-job,kafka-sidecar-test-job-2)'"
    echo ""
    echo "# Wait for both to complete:"
    echo "kubectl wait --for=condition=complete --timeout=300s job/kafka-sidecar-test-job job/kafka-sidecar-test-job-2 -n $NAMESPACE"
    echo ""
    echo "# Delete both jobs:"
    echo "kubectl delete job kafka-sidecar-test-job kafka-sidecar-test-job-2 -n $NAMESPACE"
else
    echo "# Stream logs:"
    echo "kubectl logs -f -n $NAMESPACE $JOB_POD"
    echo ""
    echo "# Check job status:"
    echo "kubectl get job kafka-sidecar-test-job -n $NAMESPACE"
    echo ""
    echo "# Wait for completion:"
    echo "kubectl wait --for=condition=complete --timeout=300s job/kafka-sidecar-test-job -n $NAMESPACE"
    echo ""
    echo "# Delete job:"
    echo "kubectl delete job kafka-sidecar-test-job -n $NAMESPACE"
fi
echo ""
