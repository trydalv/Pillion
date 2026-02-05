# Kafka TCP Sidecar Helm Chart

**The recommended way to deploy Kafka TCP Sidecar on Kubernetes.**

This Helm chart provides a clean, intuitive way to deploy the sidecar with production-ready defaults.

## Prerequisites

- Kubernetes 1.19+
- Helm 3.0+
- Access to a Kafka cluster

## Quick Start

### Sidecar Mode (Recommended)

Deploy ConfigMap and Service, then add the sidecar container to your application pods for ultra-low latency (500µs-1ms).

```bash
# Production deployment
helm install kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
  -f deployment/helm/kafka-tcp-sidecar/examples/sidecar-production.yaml \
  --set kafka.bootstrapServers="your-kafka-broker:9092"

# Development/testing
helm install kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
  -f deployment/helm/kafka-tcp-sidecar/examples/sidecar-development.yaml
```

Then add the sidecar to your application deployment (see [examples/application-deployment.yaml](kafka-tcp-sidecar/examples/application-deployment.yaml)).

### Standalone Mode (Alternative)

Deploy as a centralized service with multiple replicas. Applications connect over the network.

```bash
# High-availability deployment
helm install kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
  -f deployment/helm/kafka-tcp-sidecar/examples/standalone-ha.yaml
```

### Custom Values Example

Create `my-values.yaml`:

```yaml
replicaCount: 3

kafka:
  bootstrapServers: "kafka-broker-1:9092,kafka-broker-2:9092,kafka-broker-3:9092"
  producer:
    compressionType: "LZ4"
    acks: "ALL"
  consumer:
    maxPollRecords: 1000

resources:
  limits:
    cpu: 2000m
    memory: 2Gi
  requests:
    cpu: 1000m
    memory: 1Gi

autoscaling:
  enabled: true
  minReplicas: 3
  maxReplicas: 20
  targetCPUUtilizationPercentage: 70
```

Then install:

```bash
helm install my-kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
  --values my-values.yaml
```

## Deployment Modes

### Standalone Mode (Default)

Deploy as a standalone service with its own Deployment:

```yaml
deploymentMode: standalone
replicaCount: 2
```

This creates:
- Deployment with 2 replicas
- Service (ClusterIP)
- ConfigMap
- ServiceAccount
- PodDisruptionBudget
- HorizontalPodAutoscaler (if enabled)

### Sidecar Mode

Create only ConfigMap and Service for use as a sidecar container:

```yaml
deploymentMode: sidecar
```

Then add to your application deployment:

```yaml
apiVersion: apps/v1
kind: Deployment
metadata:
  name: my-app
spec:
  template:
    spec:
      containers:
      - name: my-app
        image: my-app:latest
        env:
        - name: KAFKA_SIDECAR_HOST
          value: "localhost"
        - name: KAFKA_SIDECAR_PORT
          value: "7000"

      - name: kafka-sidecar
        image: kafka-tcp-sidecar:latest
        ports:
        - containerPort: 7000
        - containerPort: 9090
        volumeMounts:
        - name: config
          mountPath: /app/config

      volumes:
      - name: config
        configMap:
          name: my-kafka-sidecar
```

## Configuration

### Key Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `deploymentMode` | Deployment mode: standalone or sidecar | `standalone` |
| `replicaCount` | Number of replicas (standalone mode) | `2` |
| `image.repository` | Image repository | `kafka-tcp-sidecar` |
| `image.tag` | Image tag | `latest` |
| `kafka.bootstrapServers` | Kafka bootstrap servers | `kafka-broker:9092` |
| `kafka.producer.compressionType` | Producer compression | `LZ4` |
| `kafka.producer.acks` | Producer acks | `ALL` |
| `kafka.consumer.maxPollRecords` | Max records per poll | `500` |
| `resources.limits.cpu` | CPU limit | `1000m` |
| `resources.limits.memory` | Memory limit | `1Gi` |
| `autoscaling.enabled` | Enable HPA | `false` |
| `serviceMonitor.enabled` | Enable Prometheus ServiceMonitor | `false` |

### Full Configuration

See [values.yaml](kafka-tcp-sidecar/values.yaml) for all available options.

## Usage Examples

### Basic Installation

```bash
helm install kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
  --set kafka.bootstrapServers="kafka:9092"
```

### Production Deployment

```bash
helm install kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
  --set replicaCount=5 \
  --set autoscaling.enabled=true \
  --set autoscaling.maxReplicas=20 \
  --set resources.limits.cpu=2000m \
  --set resources.limits.memory=2Gi \
  --set podDisruptionBudget.enabled=true \
  --set kafka.bootstrapServers="kafka-1:9092,kafka-2:9092,kafka-3:9092"
```

### Enable Monitoring

```bash
helm install kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
  --set serviceMonitor.enabled=true \
  --set serviceMonitor.interval=15s
```

### Custom Namespace

```bash
helm install kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
  --namespace kafka \
  --create-namespace \
  --set kafka.bootstrapServers="kafka:9092"
```

## Upgrading

```bash
# Upgrade with new values
helm upgrade kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
  --set replicaCount=5

# Upgrade with values file
helm upgrade kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
  --values my-values.yaml
```

## Uninstalling

```bash
helm uninstall kafka-sidecar
```

## Testing

```bash
# Test chart rendering
helm template kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
  --set kafka.bootstrapServers="kafka:9092"

# Lint the chart
helm lint ./deployment/helm/kafka-tcp-sidecar

# Dry run installation
helm install kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
  --dry-run --debug \
  --set kafka.bootstrapServers="kafka:9092"
```

## Accessing the Sidecar

### From Within the Cluster

```kotlin
val client = KafkaSidecarClient("kafka-sidecar", 7000)
```

### Port Forwarding (Development)

```bash
kubectl port-forward svc/kafka-sidecar 7000:7000 9090:9090

# Use localhost
val client = KafkaSidecarClient("localhost", 7000)

# Check metrics
curl http://localhost:9090/actuator/prometheus
curl http://localhost:9090/health
```

## Monitoring

### Prometheus Integration

Enable ServiceMonitor for Prometheus Operator:

```yaml
serviceMonitor:
  enabled: true
  interval: 15s
  scrapeTimeout: 10s
  labels:
    prometheus: kube-prometheus
```

### Metrics Endpoints

- `/actuator/prometheus` - Prometheus metrics
- `/metrics` - Alternative metrics endpoint
- `/health` - Health check
- `/ready` - Readiness probe
- `/alive` - Liveness probe

### Key Metrics

```
kafka_producer_messages_sent_total{topic}
kafka_consumer_messages_received_total{topic}
tcp_connections_active
tcp_requests_total{message_type}
tcp_request_duration_seconds{message_type}
```

## Troubleshooting

### Check Pod Status

```bash
kubectl get pods -l app.kubernetes.io/name=kafka-tcp-sidecar
kubectl describe pod <pod-name>
kubectl logs <pod-name>
```

### Check Configuration

```bash
kubectl get configmap kafka-sidecar -o yaml
```

### Test Connectivity

```bash
# Port forward
kubectl port-forward svc/kafka-sidecar 7000:7000

# Test TCP connection
nc -zv localhost 7000

# Check health
curl http://localhost:9090/health
```

### Common Issues

**Connection refused:**
- Check if service is running: `kubectl get svc kafka-sidecar`
- Check if pods are ready: `kubectl get pods`
- Check logs: `kubectl logs -l app.kubernetes.io/name=kafka-tcp-sidecar`

**Kafka connection errors:**
- Verify `kafka.bootstrapServers` is correct
- Check ConfigMap: `kubectl get cm kafka-sidecar -o yaml`
- Test Kafka connectivity from pod: `kubectl exec <pod> -- nc -zv kafka-broker 9092`

## Advanced Configuration

### Rack Awareness

```yaml
kafka:
  rack:
    awareness:
      enabled: true
      rackId: "us-west-2a"
```

### Custom Environment Variables

```yaml
extraEnv:
- name: JAVA_OPTS
  value: "-Xmx1536m -Xms1024m"
- name: LOG_LEVEL
  value: "DEBUG"
```

### Additional Volumes

```yaml
extraVolumes:
- name: ssl-certs
  secret:
    secretName: kafka-ssl-certs

extraVolumeMounts:
- name: ssl-certs
  mountPath: /etc/ssl/kafka
  readOnly: true
```

### Node Affinity

```yaml
affinity:
  nodeAffinity:
    requiredDuringSchedulingIgnoredDuringExecution:
      nodeSelectorTerms:
      - matchExpressions:
        - key: kafka-client
          operator: In
          values:
          - "true"
```

## Best Practices

1. **Always set resource limits** - Prevent resource exhaustion
2. **Enable PodDisruptionBudget** - Ensure availability during updates
3. **Use autoscaling in production** - Handle variable load
4. **Enable monitoring** - Track performance and issues
5. **Test in staging first** - Validate configuration before production
6. **Use specific image tags** - Avoid `latest` in production

## License

See root project LICENSE file.
