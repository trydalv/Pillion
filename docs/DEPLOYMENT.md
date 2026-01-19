# Kafka Sidecar Kubernetes Deployment Guide

This guide explains how to deploy the Kafka Sidecar to Kubernetes for testing and production use.

## Overview

The Kafka Sidecar is designed to run as a sidecar container alongside your application in Kubernetes, providing high-performance access to Kafka using a custom binary TCP protocol.

## Architecture in Kubernetes

```
┌─────────────────────────────────────────────────────┐
│ Pod: my-app                                         │
├─────────────────────────────────────────────────────┤
│                                                     │
│  ┌─────────────────┐      ┌──────────────────────┐ │
│  │ App Container   │◄────►│ Kafka Sidecar        │ │
│  │                 │ TCP  │                      │ │
│  │ (Your App)      │ 7000 │ Port 7000: TCP       │ │
│  │                 │      │ Port 9092: Metrics   │ │
│  └─────────────────┘      └──────────────────────┘ │
│           │                         │               │
└───────────┼─────────────────────────┼───────────────┘
            │                         │
            │                         ▼
            │              ┌──────────────────────┐
            │              │ Kafka Cluster        │
            └─────────────►│ (via Service DNS)    │
                          └──────────────────────┘
```

## Prerequisites

1. **Kubernetes cluster** with kubectl configured
2. **Docker** installed locally
3. **Access to Kafka cluster** from within Kubernetes
4. One of the following (for local testing):
   - Minikube
   - Kind
   - Docker Desktop with Kubernetes

## Quick Start

### 1. Build and Deploy

The easiest way to deploy is using the provided script:

```bash
./deployment/scripts/build-and-deploy.sh
```

This script will:
- Build the Docker image
- Load it into your local cluster (minikube/kind)
- Create the namespace if needed
- Deploy the sidecar with a test client
- Wait for readiness

### 2. Verify Deployment

Check that the pods are running:

```bash
kubectl get pods -n confluent-operator -l app=kafka-sidecar-test
```

Expected output:
```
NAME                                  READY   STATUS    RESTARTS   AGE
kafka-sidecar-test-xxxxxxxxxx-xxxxx   2/2     Running   0          30s
```

### 3. Check Logs

View sidecar logs:

```bash
kubectl logs -n confluent-operator -l app=kafka-sidecar-test -c kafka-sidecar -f
```

You should see:
```
TCP server started on port 7000
Metrics server started successfully on http://0.0.0.0:9092
All services started successfully
```

### 4. Test the Sidecar

Access the test client container:

```bash
POD=$(kubectl get pods -n confluent-operator -l app=kafka-sidecar-test -o jsonpath='{.items[0].metadata.name}')
kubectl exec -it -n confluent-operator $POD -c test-client -- sh
```

Inside the pod, test connectivity:

```sh
# Check if sidecar is reachable
nc -zv localhost 7000  # Should connect

# Check metrics endpoint
wget -qO- http://localhost:9092/health
# Should return: {"status":"UP","uptime":...}

# Check Prometheus metrics
wget -qO- http://localhost:9092/metrics | head -20
```

## Manual Deployment Steps

If you prefer to deploy manually:

### 1. Build Docker Image

```bash
docker build -t kafka-sidecar-kotlin-native-tcp:latest .
```

### 2. Load Image into Cluster

**For Minikube:**
```bash
minikube image load kafka-sidecar-kotlin-native-tcp:latest
```

**For Kind:**
```bash
kind load docker-image kafka-sidecar-kotlin-native-tcp:latest
```

**For Remote Registry:**
```bash
docker tag kafka-sidecar-kotlin-native-tcp:latest your-registry.com/kafka-sidecar:latest
docker push your-registry.com/kafka-sidecar:latest
# Update image in deployment/kubernetes/test/test-deployment.yaml
```

### 3. Deploy to Kubernetes

```bash
kubectl apply -f deployment/kubernetes/test/test-deployment.yaml -n confluent-operator
```

### 4. Wait for Ready

```bash
kubectl wait --for=condition=available --timeout=120s \
    deployment/kafka-sidecar-test -n confluent-operator
```

## Configuration

### Environment Variables

The sidecar configuration is managed via ConfigMap (`kafka-sidecar-config`). Key settings:

```yaml
server:
  tcp-port: 7000        # TCP protocol port
  metrics-port: 9092    # HTTP metrics port

kafka:
  bootstrap-servers: cluster1-0.cluster1.confluent-operator.svc.cluster.local:9071

  producer:
    compression-type: LZ4
    acks: ALL
    enable-idempotence: true

  consumer:
    enable-auto-commit: false
    isolation-level: READ_COMMITTED
```

### Update Configuration

1. Edit `deployment/kubernetes/test/test-deployment.yaml` ConfigMap section
2. Reapply:
   ```bash
   kubectl apply -f deployment/kubernetes/test/test-deployment.yaml -n confluent-operator
   ```
3. Restart pods:
   ```bash
   kubectl rollout restart deployment/kafka-sidecar-test -n confluent-operator
   ```

## Testing from Your Application

### Using the Kotlin Client Library

In your application code:

```kotlin
import com.kafka.sidecar.client.KafkaSidecarClient
import com.kafka.sidecar.protocol.ProducerMessage

// Create client (connects to sidecar via localhost in same pod)
val client = KafkaSidecarClient("localhost", 7000)

// Produce messages
client.produce("orders", listOf(
    ProducerMessage(
        key = "order-123",
        value = """{"amount": 99.99}"""
    )
))

// Consume messages
val messages = client.consume(
    topics = listOf("orders"),
    groupId = "my-app-group",
    timeout = 5000
)

messages.messages.forEach { msg ->
    println("Received: ${msg.value}")
}

// Commit offsets
client.commit("my-app-group", listOf("orders"))

// Close client
client.close()
```

### Deploying Your Application with Sidecar

Modify your application's Deployment to include the sidecar:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: my-app
spec:
  template:
    spec:
      containers:
      # Your application
      - name: app
        image: my-app:latest
        env:
        - name: KAFKA_SIDECAR_HOST
          value: "localhost"
        - name: KAFKA_SIDECAR_PORT
          value: "7000"

      # Kafka sidecar
      - name: kafka-sidecar
        image: kafka-sidecar-kotlin-native-tcp:latest
        ports:
        - containerPort: 7000
        - containerPort: 9092
        volumeMounts:
        - name: config
          mountPath: /app/config
        resources:
          requests:
            memory: "512Mi"
            cpu: "250m"
          limits:
            memory: "1Gi"
            cpu: "1000m"

      volumes:
      - name: config
        configMap:
          name: kafka-sidecar-config
```

## Monitoring

### Health Checks

- **Liveness**: TCP socket on port 7000
- **Readiness**: HTTP GET `/health` on port 9092

### Prometheus Metrics

The sidecar exposes Prometheus metrics at:
- `/actuator/prometheus` (Spring Boot Actuator compatible)
- `/metrics` (alternative endpoint)

Port-forward to access locally:
```bash
kubectl port-forward -n confluent-operator svc/kafka-sidecar-test 9092:9092
curl http://localhost:9092/metrics
```

Key metrics:
- `kafka_producer_messages_sent_total` - Total messages produced
- `kafka_consumer_messages_received_total` - Total messages consumed
- `tcp_connections_active` - Active TCP connections
- `tcp_request_duration_seconds` - Request latency

## Troubleshooting

### Pod Not Starting

Check pod events:
```bash
kubectl describe pod -n confluent-operator <pod-name>
```

Check logs:
```bash
kubectl logs -n confluent-operator <pod-name> -c kafka-sidecar
```

Common issues:
- Image pull errors: Check `imagePullPolicy` and image name
- Config mount errors: Verify ConfigMap exists
- Memory issues: Check resource limits

### Cannot Connect to Kafka

Check if sidecar can reach Kafka:
```bash
kubectl exec -n confluent-operator <pod-name> -c kafka-sidecar -- \
  wget -qO- http://localhost:9092/health
```

Verify Kafka bootstrap servers in ConfigMap:
```bash
kubectl get configmap -n confluent-operator kafka-sidecar-config -o yaml
```

Check network policies allow pod-to-pod communication.

### High Latency or Timeouts

Check resource usage:
```bash
kubectl top pod -n confluent-operator <pod-name> --containers
```

Increase resource limits if needed:
```yaml
resources:
  limits:
    memory: "2Gi"  # Increase from 1Gi
    cpu: "2000m"   # Increase from 1000m
```

Check Kafka cluster health:
```bash
kubectl exec -n confluent-operator cluster1-0 -- \
  kafka-broker-api-versions --bootstrap-server localhost:9071
```

## Cleanup

Remove the test deployment:

```bash
kubectl delete -f deployment/kubernetes/test/test-deployment.yaml -n confluent-operator
```

Remove the Docker image:

```bash
docker rmi kafka-sidecar-kotlin-native-tcp:latest
```

## Production Considerations

1. **Resource Limits**: Tune based on your workload
   - Start with 512Mi memory, 250m CPU
   - Monitor and adjust based on actual usage

2. **High Availability**: Run multiple replicas of your application
   - Each pod gets its own sidecar
   - Sidecars are stateless and independently scalable

3. **Security**:
   - Use NetworkPolicies to restrict pod communication
   - Configure Kafka authentication (SASL/SSL) in ConfigMap
   - Use Secrets for sensitive configuration

4. **Monitoring**:
   - Set up Prometheus to scrape `/metrics` endpoint
   - Create alerts for high latency, errors, connection pool exhaustion
   - Monitor memory and CPU usage

5. **Configuration Management**:
   - Use separate ConfigMaps per environment (dev/staging/prod)
   - Version your configurations in Git
   - Use Helm charts for complex deployments

## Next Steps

- Review [CLAUDE.md](./CLAUDE.md) for protocol details and architecture
- Review [FILES.md](./FILES.md) for codebase structure
- Check [examples/](../examples/) for client usage examples
- Set up Prometheus monitoring
- Configure your application to use the sidecar

## Support

For issues or questions:
- Check logs: `kubectl logs -n <namespace> <pod> -c kafka-sidecar`
- Review metrics: `kubectl port-forward svc/kafka-sidecar-test 9092:9092`
- Validate configuration: `kubectl get configmap kafka-sidecar-config -o yaml`
