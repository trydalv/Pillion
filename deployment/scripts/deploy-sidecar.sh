#!/usr/bin/env bash
set -euo pipefail

# Build and Deploy Kafka Sidecar to Kubernetes
# This script builds the Docker image and deploys it to your K8s cluster

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
cd "$PROJECT_ROOT"

# Configuration
IMAGE_NAME="${IMAGE_NAME:-kafka-sidecar-kotlin-native-tcp}"
IMAGE_TAG="${IMAGE_TAG:-latest}"
NAMESPACE="${NAMESPACE:-confluent-operator}"
SKIP_BUILD="${SKIP_BUILD:-false}"
CREATE_TOPICS="${CREATE_TOPICS:-true}"
DEPLOY_BOTH="${DEPLOY_BOTH:-false}"  # Create topics for both test clients

echo "=========================================="
echo "Kafka Sidecar Build and Deploy"
echo "=========================================="
echo "Image: $IMAGE_NAME:$IMAGE_TAG"
echo "Namespace: $NAMESPACE"
echo ""

# Step 1: Build Docker image
if [ "$SKIP_BUILD" != "true" ]; then
    echo "Step 1: Building Docker image..."
    docker build -f deployment/docker/Dockerfile -t "$IMAGE_NAME:$IMAGE_TAG" .
    echo "✓ Docker image built successfully"
    echo ""
else
    echo "Step 1: Skipping build (SKIP_BUILD=true)"
    echo ""
fi

# Step 2: Load image into cluster (for local K8s like minikube, kind)
echo "Step 2: Loading image into cluster..."
if command -v minikube &> /dev/null && minikube status &> /dev/null; then
    echo "  Detected Minikube - loading image..."
    minikube image load "$IMAGE_NAME:$IMAGE_TAG"
    echo "✓ Image loaded into Minikube"
elif command -v kind &> /dev/null && kind get clusters 2>/dev/null | grep -q "."; then
    CLUSTER=$(kind get clusters | head -n1)
    echo "  Detected Kind cluster: $CLUSTER - loading image..."
    kind load docker-image "$IMAGE_NAME:$IMAGE_TAG" --name "$CLUSTER"
    echo "✓ Image loaded into Kind"
else
    echo "  No local K8s cluster detected (minikube/kind)"
    echo "  Assuming image is available in cluster registry"
fi
echo ""

# Step 3: Create namespace if it doesn't exist
echo "Step 3: Checking namespace..."
if kubectl get namespace "$NAMESPACE" &> /dev/null; then
    echo "✓ Namespace $NAMESPACE already exists"
else
    echo "  Creating namespace $NAMESPACE..."
    kubectl create namespace "$NAMESPACE"
    echo "✓ Namespace created"
fi
echo ""

# Step 4: Deploy to Kubernetes
echo "Step 4: Deploying to Kubernetes..."
kubectl apply -f deployment/kubernetes/test/test-deployment.yaml -n "$NAMESPACE"
echo "✓ Deployment applied"
echo ""

# Step 5: Wait for deployment to be ready
echo "Step 5: Waiting for deployment to be ready..."
kubectl wait --for=condition=available --timeout=120s \
    deployment/kafka-sidecar-test -n "$NAMESPACE" || {
    echo "⚠ Deployment not ready within timeout"
    echo "Check status with: kubectl get pods -n $NAMESPACE"
    echo "Check logs with: kubectl logs -n $NAMESPACE -l app=kafka-sidecar-test -c kafka-sidecar"
    exit 1
}
echo "✓ Deployment is ready"
echo ""

# Step 6: Create Kafka topics
if [ "$CREATE_TOPICS" = "true" ]; then
    echo "Step 6: Creating Kafka topics..."
    echo ""

    # Get Kafka broker pod - try multiple label selectors for different Kafka distributions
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
        echo "⚠ Could not find Kafka broker pod"
        echo "  Skipping topic creation - topics may need to be created manually"
        echo "  Or Kafka auto-create is enabled"
    else
        echo "  Found Kafka broker: $KAFKA_POD"
        echo ""

        # Create orders-1 topic (for test client 1)
        echo "  Creating topic: orders-1..."
        kubectl exec -n "$NAMESPACE" "$KAFKA_POD" -- kafka-topics \
            --bootstrap-server localhost:9092 \
            --create --if-not-exists \
            --topic orders-1 \
            --partitions 3 \
            --replication-factor 1 2>&1 | grep -v "already exists" || true
        echo "  ✓ Topic orders-1 ready"

        # Create orders-2 topic if DEPLOY_BOTH is true
        if [ "$DEPLOY_BOTH" = "true" ]; then
            echo "  Creating topic: orders-2..."
            kubectl exec -n "$NAMESPACE" "$KAFKA_POD" -- kafka-topics \
                --bootstrap-server localhost:9092 \
                --create --if-not-exists \
                --topic orders-2 \
                --partitions 3 \
                --replication-factor 1 2>&1 | grep -v "already exists" || true
            echo "  ✓ Topic orders-2 ready"
        fi

        echo ""
        echo "✓ Topics created"
    fi
    echo ""
else
    echo "Step 6: Skipping topic creation (CREATE_TOPICS=false)"
    echo ""
fi

# Step 7: Show deployment info
echo "=========================================="
echo "Deployment Complete!"
echo "=========================================="
echo ""
echo "Pod status:"
kubectl get pods -n "$NAMESPACE" -l app=kafka-sidecar-test
echo ""
echo "Service:"
kubectl get svc -n "$NAMESPACE" kafka-sidecar-test
echo ""
echo "=========================================="
echo "Useful commands:"
echo "=========================================="
echo ""
echo "# Check pod logs (sidecar):"
echo "kubectl logs -n $NAMESPACE -l app=kafka-sidecar-test -c kafka-sidecar -f"
echo ""
echo "# Check metrics:"
POD=$(kubectl get pods -n "$NAMESPACE" -l app=kafka-sidecar-test -o jsonpath='{.items[0].metadata.name}' 2>/dev/null || echo "<pod-name>")
echo "kubectl exec -n $NAMESPACE $POD -c test-client -- wget -qO- http://localhost:9092/metrics"
echo ""
echo "# Run test client:"
echo "kubectl exec -it -n $NAMESPACE $POD -c test-client -- sh"
echo ""
echo "# Port-forward to access sidecar locally:"
echo "kubectl port-forward -n $NAMESPACE svc/kafka-sidecar-test 7000:7000 9092:9092"
echo ""
echo "# Delete deployment:"
echo "kubectl delete -f deployment/kubernetes/test/test-deployment.yaml -n $NAMESPACE"
echo ""
