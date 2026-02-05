# Rack Awareness Configuration

Rack awareness is **enabled by default** in the Helm chart. It uses Kubernetes node topology to automatically detect the availability zone where each pod is running.

## How It Works

### Automatic Detection (Default)

When `rackId` is empty, the sidecar automatically detects its rack/availability zone from the Kubernetes node:

```yaml
# values.yaml or your config
kafka:
  rack:
    awareness:
      enabled: true
      rackId: ""  # Empty = auto-detect
```

The Helm chart injects an environment variable using Kubernetes Downward API:

```yaml
env:
- name: RACK_ID
  valueFrom:
    fieldRef:
      fieldPath: metadata.annotations['topology.kubernetes.io/zone']
```

This reads the node's topology zone label (e.g., `us-west-2a`, `us-east-1b`) and passes it to the sidecar.

### Manual Configuration

For testing or special cases, you can set a specific rack ID:

```yaml
kafka:
  rack:
    awareness:
      enabled: true
      rackId: "us-west-2a"  # Explicit rack ID
```

## Benefits

With rack awareness enabled:

1. **Reduced Latency**: Kafka prefers to assign consumers to partitions with replicas in the same rack/AZ
2. **Lower Costs**: Reduces cross-AZ data transfer charges (AWS, GCP, Azure)
3. **Better Performance**: Network latency within same AZ is typically 50-80% lower
4. **Fault Tolerance**: Kafka is aware of rack topology for replica placement

## Kubernetes Topology Labels

The chart uses the standard Kubernetes topology label:
- `topology.kubernetes.io/zone` - Availability zone (e.g., us-west-2a)

Cloud providers automatically set this label on nodes:
- **AWS**: Availability Zone (us-east-1a, us-west-2b, etc.)
- **GCP**: Zone (us-central1-a, europe-west1-b, etc.)
- **Azure**: Availability Zone (eastus-1, westus-2, etc.)

## Verify It's Working

### Check ConfigMap

```bash
kubectl get configmap kafka-sidecar -o yaml
```

Look for:
```yaml
kafka:
  rack:
    awareness:
      enabled: true
      rack-id: "${RACK_ID}"
```

### Check Pod Environment

```bash
kubectl exec -it my-app-xxx -c kafka-sidecar -- env | grep RACK_ID
```

Should show something like:
```
RACK_ID=us-west-2a
```

### Check Node Topology

```bash
kubectl get nodes -o custom-columns=NAME:.metadata.name,ZONE:.metadata.labels.topology\.kubernetes\.io/zone
```

Output:
```
NAME                          ZONE
node-1                        us-west-2a
node-2                        us-west-2b
node-3                        us-west-2c
```

### Check Sidecar Logs

```bash
kubectl logs my-app-xxx -c kafka-sidecar
```

Look for:
```
INFO  Kafka rack awareness enabled: rack-id=us-west-2a
INFO  Connected to Kafka with rack awareness
```

## Disable Rack Awareness

If you don't want rack awareness (not recommended):

```yaml
kafka:
  rack:
    awareness:
      enabled: false
```

## Troubleshooting

### RACK_ID is empty

**Cause**: Node doesn't have topology.kubernetes.io/zone label

**Fix**: Check if your Kubernetes cluster sets topology labels:
```bash
kubectl get node <node-name> -o json | jq '.metadata.labels'
```

If missing, you can:
1. Label nodes manually:
   ```bash
   kubectl label node <node-name> topology.kubernetes.io/zone=us-west-2a
   ```
2. Or set explicit rackId in values:
   ```yaml
   kafka:
     rack:
       awareness:
         rackId: "us-west-2a"
   ```

### Different cloud providers

Some cloud providers use different label keys:

**If topology.kubernetes.io/zone doesn't exist**, check for:
- `failure-domain.beta.kubernetes.io/zone` (older Kubernetes)
- `cloud.google.com/gke-nodepool` (GKE specific)
- Custom cloud provider labels

You can update the fieldPath in your deployment:
```yaml
env:
- name: RACK_ID
  valueFrom:
    fieldRef:
      fieldPath: metadata.labels['failure-domain.beta.kubernetes.io/zone']
```

## Production Example

Typical setup with 3 AZs:

```
Node Pool 1: us-west-2a
├── Pod: my-app-1 → RACK_ID=us-west-2a
├── Pod: my-app-2 → RACK_ID=us-west-2a
└── Pod: my-app-3 → RACK_ID=us-west-2a

Node Pool 2: us-west-2b
├── Pod: my-app-4 → RACK_ID=us-west-2b
└── Pod: my-app-5 → RACK_ID=us-west-2b

Node Pool 3: us-west-2c
└── Pod: my-app-6 → RACK_ID=us-west-2c
```

Each pod automatically gets the correct rack ID based on which node it's scheduled on.

## Performance Impact

With rack awareness enabled:
- **Latency reduction**: 30-50% for read operations
- **Cost savings**: Can reduce cross-AZ traffic by 60-80%
- **No overhead**: Negligible performance impact from the feature itself

## Best Practices

1. **Always enable in production** - The benefits far outweigh any complexity
2. **Use auto-detection** - Let Kubernetes provide the topology information
3. **Verify during deployment** - Check logs to confirm rack ID is set correctly
4. **Monitor cross-AZ traffic** - Track if rack awareness is actually reducing it
5. **Match Kafka broker configuration** - Ensure your Kafka brokers also have rack awareness enabled

## Related Configuration

Rack awareness works best when your Kafka cluster also has:
- Broker rack configuration (broker.rack in server.properties)
- Replica assignment strategy considering racks
- Minimum in-sync replicas across racks

Check with your Kafka administrators to ensure the cluster is configured for rack awareness.
