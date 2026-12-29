# Optional lag scaling for the Confluent worker

Keep [the fixed base](../confluent/README.md) at zero until preflight passes. Run `./deployment/verify.ps1` from the repository root to render both examples offline. Never sync the placeholder overlay. Once enabled it requests at least two pods and removes Deployment replica ownership from Git.

## Rollout

1. Prepare a namespace with KEDA CRDs and operator, native sidecar support, working preflight and a healthy fixed-size worker. Verify committed offsets for the exact group. The worker stops on missing offsets. KEDA's earliest policy estimates lag only.
2. Replace the workload name everywhere, including the Kustomize patch and Argo CD ignore rule. Match the bootstrap server, topic and group in [lag.yaml](lag.yaml) to the worker. Reference a separately provisioned, least-privilege scaler Secret with `username` and `password` keys. The application gets no Kafka credentials.
3. Start with the live fixed count as the minimum and fallback. Size the ceiling to useful partitions, quota and the measured handler budget. The example uses 2–12 pods, a target of 20,000 records per replica and a five-minute downscale window. These are test values. One hot partition cannot be split by adding consumers. Review multiple subscriptions separately.
4. Update the existing Argo CD Application using [this example](application.example.yaml) as a guide. Apply the scoped replica ignore and `RespectIgnoreDifferences` first. Then switch its source to the scaled overlay and sync. Avoid competing Applications or HPAs. Inspect the rendered diff, ScaledObject conditions, generated HPA and actual replica count.
5. In staging, build lag, resync Argo during scale-out, drain the backlog and observe downscale. Exercise missing scaler access, skew, a rollout and group handoff. Record rebalance duration, committed offsets, duplicate effects and lag recovery. Check fallback behavior during a sustained scaler error.

## Return to a fixed count

Choose a safe count from measured load. Prepare a fixed overlay with that explicit nonzero count and the last compatible image, config and Secret versions. Pause automatic sync during the transition. Keep the current group and catalog. Remove the ScaledObject through Git and prune it with the replica ignore still active. Verify the generated HPA is gone and inspect the actual replica count. Then remove the scoped ignore, restore Git ownership and sync the fixed count. Verify group progress, drain behavior, idempotency and retention headroom before resuming automatic sync. Do not sync the zero-replica example as a rollback or reset offsets to clear lag.

The shared Helm/application template adapter remains deferred. The platform's existing controller owns topics and ACLs.
