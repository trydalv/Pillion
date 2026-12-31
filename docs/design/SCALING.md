# Horizontal scaling and KEDA

[Home](../../README.md) · [Local test](../../bench/README.md) · [KEDA overlay and rollback](../../deployment/scaled/README.md) · [Operations](../operations/OPERATIONS.md)

## Decision

Scale an application worker and its Go sidecar together. Keep gRPC on loopback. Use one stable consumer group per logical subscription across replicas. Kafka assigns partitions and stores progress. The sidecar has no scaling API, Kubernetes credentials or peer discovery. All business state must survive pod replacement as appropriate for the application.

Use the same pod for API and background work when their scaling requirements align. Otherwise deploy a separate worker Deployment using the same application image with a worker entry point. Keep the API Deployment out of the worker subscription, scale it on request demand and scale workers from Kafka lag. An upstream producer tied to a single input stream needs a separate sharding strategy. Adding consumers cannot increase its source rate.

~~~mermaid
flowchart TD
    Kafka["Kafka topic and group offsets"] -->|Lag| KEDA["KEDA metrics"]
    KEDA --> HPA["Generated HPA"]
    HPA --> D["Worker Deployment"]
    D --> A["Pod A with local sidecar"]
    D --> B["Pod B with local sidecar"]
    Kafka -->|Partition subset A| A
    Kafka -->|Partition subset B| B
~~~

## What changed after local testing

Measure recovery at a known fixed worker count before enabling lag scaling. In the [local group test](../evidence/M1-local.md#consumer-group-scaling-and-crash-recovery-b03fe34) the producer limited aggregate demand. The p99 for four prestarted workers was 370 ms versus 151 ms for one. One trial per setting cannot establish a causal effect. The test used benchmark workers and did not exercise the current SDK, KEDA or Argo CD.

Repeat the same backlog with fixed and scaled workers. Measure time to first useful delivery on a new pod, time to clear lag, oldest outstanding age, assignment churn, duplicate effects and cost. Test a downstream outage with a hot partition. A new worker has no local breaker history. Added workers may increase pressure on the failing dependency. Set a safe ceiling and a measured fallback for scaler failure under load. Retain fixed replicas where scaling offers no useful recovery benefit.

## Capacity model

Start with 12 evenly loaded partitions in the local experiment. With 100,000 records/s across a subscription, 1, 2, 4 and 6 workers would ideally see 100k, 50k, 25k and about 16.7k each. Compare real measurements with that prediction. The proposed 10k–25k per pod is a test range. The actual ceiling depends on the slowest of broker, network, worker, handler and downstream dependencies.

Use a stable key and compatible partitioner. Preserve sequential processing per partition or per key when required. One partition has one owner within the group. Check the busiest partition and oldest event age. A hot key, global ordering constraint or slow database can prevent useful scaling. Do not repartition or skip a blocked event automatically. Adding partitions can move a key and [break its order](ARCHITECTURE.md#order-and-throughput). Keep distinct groups when independent applications each require a copy.

## KEDA integration for Argo CD

The example is an opt-in design for the worker Deployment. It assumes KEDA and its CRDs are installed separately by the platform. Do not install or apply it from a local benchmark. Replace the deliberately invalid broker, namespace, topic, subscription group, target and reference to an existing Secret. Confirm authentication, installed KEDA version and network access from the scaler to Confluent Cloud. The example uses SASL/PLAIN over verified TLS. The operator needs authorized offset and metadata access. Do not mount those credentials into the application. Topic and ACL management stays with the existing controller.

1. Match group, topic and bootstrap servers between the workload and scaler. The [worker](../../deployment/confluent/config/sidecar.json) stops on missing checkpoints. The [scaler](../../deployment/scaled/lag.yaml) estimates from earliest. Review [bootstrap](../operations/RECOVERY.md) for new partitions. The scaler's offset reset policy determines its lag estimate when no offset exists. It does not set the consumer's starting position. Never silently reset expired progress.
2. Start at two replicas for availability and cap at the useful partition count or a lower downstream limit. Keep scale-to-zero out of the first pilot. A zero floor needs separate validation for new groups and idle subscriptions.
3. KEDA supplies lag metrics and manages the HPA. Do not attach another HPA. Omit a fixed replica count from the continuously reconciled worker manifest. If the shared template must render replicas, scope Argo CD's ignore rule to this Deployment and /spec/replicas and use RespectIgnoreDifferences=true. Preserve normal reconciliation for the rest of the workload.
4. Use one trigger per subscription for a shared workload. Multiple HPA metrics normally select the largest recommendation, so aggregate contention must be tested. Separate deployments when workloads need independent limits or different recovery policies.
5. Roll out the chart integration later. Pin versions and use a non-production group and disposable sink for the first exercise.

## Tuning and failure behaviour

Lag is uncommitted records, not records per second. With average lag target 20,000 records per replica, 80,000 total lag suggests roughly four workers before HPA tolerance, stabilization and limits. It does not guarantee that 100,000 records/s will select four. The example number is illustrative. Use measured per-worker processing rate and tolerated queue time to choose an initial target. Include commit cadence, metric sampling, pod startup and rebalance time. A burst shorter than this reaction time needs pre-provisioned capacity.

Use HPA downscale stabilization and rate limits for positive replica counts. The sample waits for a 300-second recommendation window and limits downscale to one pod per minute. Do not rely on KEDA cooldown for ordinary scale-down above zero. Each scale operation can move ownership. Drain with a deadline and invalidate stale acknowledgements as in the [delivery design](ARCHITECTURE.md).

Alert on oldest event age, lag slope, stale commits, assignment churn, throttling, scaler errors and saturation at the replica cap. If the scaler cannot fetch metrics, investigate credentials and connectivity before changing offsets. Plan rollback by removing autoscaling ownership and restoring a known-safe fixed count through Git, preserving group identity and offsets.

## Acceptance gates

- Docker Compose verifies real group assignments, orderly per-partition processing, offsets, post-crash redelivery and reconciliation on one host. Its test ledger belongs to the benchmark. The production sidecar requires no shared volume.
- In staging validate the installed CRDs with server-side dry run. Exercise a sustained backlog across several scaling cycles, an idle period, a worker loss, skewed keys and a scaler credential failure. Observe ScaledObject conditions, HPA desired/current replicas, committed lag, peak event age, per-pod resources and the destination ledger. Verify Argo CD sync leaves replica control with the HPA.
- Accept scaling only if additional ready workers improve backlog recovery within agreed latency and resource budgets, every event reconciles, duplicates are safe, no committed gap occurs and scale-down avoids churn. Record limits and actual timings. A single-machine comparison cannot prove multi-node capacity.

## References

[KEDA Kafka scaler](https://keda.sh/docs/2.21/scalers/apache-kafka/) · [ScaledObject settings](https://keda.sh/docs/2.21/reference/scaledobject-spec/) · [Argo CD sync options](https://argo-cd.readthedocs.io/en/stable/user-guide/sync-options/) · [Kafka consumer groups](https://kafka.apache.org/41/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html)
