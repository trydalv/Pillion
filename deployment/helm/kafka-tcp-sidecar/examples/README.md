# Kafka TCP Sidecar - Configuration Examples

This directory contains ready-to-use Helm values files for common deployment scenarios.

## Quick Start

### 1. Sidecar Mode (Recommended)

Deploy the sidecar configuration only. You add the sidecar container to your application pods.

**Production:**
```bash
helm install kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
  -f examples/sidecar-production.yaml \
  --set kafka.bootstrapServers="your-kafka-broker:9092"
```

**Development:**
```bash
helm install kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
  -f examples/sidecar-development.yaml
```

Then deploy your application with the sidecar container:
```bash
kubectl apply -f examples/application-deployment.yaml
```

### 2. Standalone Mode

Deploy as a centralized service with multiple replicas. Applications connect over the network.

**High Availability:**
```bash
helm install kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
  -f examples/standalone-ha.yaml
```

## Configuration Files

### [sidecar-production.yaml](sidecar-production.yaml)
**Production-ready sidecar configuration**

Features:
- Sidecar mode (ConfigMap + Service only)
- Production-grade Kafka settings
- Resource limits optimized for production
- Security contexts enabled
- Health probes configured

Use when:
- Deploying to production
- Need ultra-low latency (500µs-1ms)
- Want strong isolation between apps

### [sidecar-development.yaml](sidecar-development.yaml)
**Development/testing configuration**

Features:
- Sidecar mode
- Lower resource requirements
- Faster feedback (shorter probe intervals)
- Debug logging enabled
- Simpler Kafka settings for testing

Use when:
- Local development (minikube, kind, docker-desktop)
- Testing and debugging
- Resource-constrained environments

### [standalone-ha.yaml](standalone-ha.yaml)
**Standalone high-availability deployment**

Features:
- Standalone mode (creates Deployment)
- 5+ replicas with autoscaling
- Pod disruption budget
- Anti-affinity for node spreading
- Prometheus ServiceMonitor
- Higher resource limits

Use when:
- Multiple applications need Kafka access
- Want centralized management
- Need independent scaling
- Resource efficiency is important

### [application-deployment.yaml](application-deployment.yaml)
**Example application deployment with sidecar**

A complete example showing how to add the Kafka TCP sidecar to your application deployment.

Features:
- Two containers in one pod (app + sidecar)
- Localhost communication
- Proper health probes
- Security contexts
- Resource limits

## Customization

### Override Kafka Brokers

```bash
helm install kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
  -f examples/sidecar-production.yaml \
  --set kafka.bootstrapServers="kafka-1:9092,kafka-2:9092,kafka-3:9092"
```

### Override Multiple Values

Create your own values file:

```yaml
# my-values.yaml
kafka:
  bootstrapServers: "my-kafka:9092"
  producer:
    compressionType: "SNAPPY"

resources:
  limits:
    memory: 2Gi
```

Deploy:
```bash
helm install kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
  -f examples/sidecar-production.yaml \
  -f my-values.yaml
```

### Enable Rack Awareness

```bash
helm install kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
  -f examples/sidecar-production.yaml \
  --set kafka.rack.awareness.enabled=true \
  --set kafka.rack.awareness.rackId="us-west-2a"
```

### Adjust Resources

```bash
helm install kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
  -f examples/sidecar-production.yaml \
  --set resources.limits.cpu=2000m \
  --set resources.limits.memory=2Gi
```

## Deployment Workflow

### Sidecar Mode (Standard Workflow)

1. **Deploy Helm chart** (creates ConfigMap + Service):
   ```bash
   helm install kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
     -f examples/sidecar-production.yaml
   ```

2. **Verify ConfigMap created**:
   ```bash
   kubectl get configmap kafka-sidecar -o yaml
   ```

3. **Deploy your application** with sidecar container:
   ```bash
   kubectl apply -f examples/application-deployment.yaml
   ```

4. **Verify pods running**:
   ```bash
   kubectl get pods -l app=my-app
   kubectl describe pod my-app-xxx
   ```

5. **Check sidecar health**:
   ```bash
   kubectl port-forward pod/my-app-xxx 9090:9090
   curl http://localhost:9090/health
   ```

### Standalone Mode (Alternative Workflow)

1. **Deploy Helm chart** (creates full Deployment):
   ```bash
   helm install kafka-sidecar ./deployment/helm/kafka-tcp-sidecar \
     -f examples/standalone-ha.yaml
   ```

2. **Verify deployment**:
   ```bash
   kubectl get deployment kafka-sidecar
   kubectl get pods -l app.kubernetes.io/name=kafka-tcp-sidecar
   ```

3. **Applications connect via Service**:
   ```kotlin
   val client = KafkaSidecarClient("kafka-sidecar", 7000)
   ```

## Testing

### Test Sidecar Connectivity

From your application container:
```bash
kubectl exec -it my-app-xxx -c my-app -- sh

# Test TCP connection to sidecar
nc -zv localhost 7000

# Check sidecar health
curl http://localhost:9090/health
```

### Test Kafka Connectivity

Check sidecar can reach Kafka:
```bash
kubectl logs my-app-xxx -c kafka-sidecar
```

Look for:
- "Started Kafka producer"
- "Connected to Kafka brokers"

### Load Test

Port forward and send test messages:
```bash
kubectl port-forward pod/my-app-xxx 7000:7000

# Use your Kafka client library
val client = KafkaSidecarClient("localhost", 7000)
// Send messages...
```

## Troubleshooting

### ConfigMap Not Found

```bash
# Check if Helm created it
kubectl get configmap kafka-sidecar

# If missing, Helm install failed
helm status kafka-sidecar
helm list
```

### Sidecar Container Won't Start

```bash
# Check logs
kubectl logs my-app-xxx -c kafka-sidecar

# Common issues:
# - ConfigMap not mounted
# - Image pull failed
# - Config file syntax error
```

### Connection Refused

```bash
# Check if sidecar is listening
kubectl exec -it my-app-xxx -c kafka-sidecar -- netstat -tln | grep 7000

# Check if using correct host (should be "localhost")
kubectl exec -it my-app-xxx -c my-app -- env | grep KAFKA_SIDECAR
```

### High Memory Usage

Adjust resources in your values file:
```yaml
resources:
  limits:
    memory: 2Gi  # Increase if needed
```

## Migration Guide

### From Plain Kubernetes Manifests

If you're currently using `deployment/kubernetes/base/`:

1. Review your current ConfigMap
2. Map settings to Helm values
3. Deploy Helm chart
4. Update application deployments
5. Remove old manifests

### From Standalone to Sidecar Mode

1. Deploy new sidecar mode Helm chart
2. Update application deployments to include sidecar container
3. Change connection from Service DNS to "localhost"
4. Test thoroughly
5. Remove standalone Helm release

## Best Practices

1. **Always use specific image tags** - Never use `:latest` in production
2. **Set resource limits** - Prevent resource exhaustion
3. **Use production values in production** - Don't use development configs
4. **Monitor metrics** - Port forward 9090 to check health
5. **Test in staging first** - Validate configuration before production
6. **Use rack awareness** - If your Kafka cluster has rack awareness
7. **Version your values files** - Keep them in Git with your application

## Next Steps

- Read the [main Helm README](../README.md) for advanced configuration
- Check the [project documentation](../../../../docs/) for architecture details
- Review [DEPLOYMENT.md](../../../../docs/DEPLOYMENT.md) for production considerations
