# Moving to another topic or cluster

[Operations](OPERATIONS.md) · [Upgrading the sidecar](../design/SIDECAR-UPGRADES.md)

**Not tried yet.** These steps come from a design review, and no test in this project covers them. Try them with synthetic events first. An ordinary [upgrade](../design/SIDECAR-UPGRADES.md#step-by-step) does not need them, and an older image does not undo them. So plan the way back before you start.

## Another address of the same cluster

The bootstrap address only helps a client to [find the brokers](https://kafka.apache.org/41/configuration/producer-configs/). First sign in to the new address with a separate client and check that the cluster ID is the same. Then change it like any other setting, by replacing the pods.

## Another topic

1. Prepare everything that reads the new topic. Compare permissions, schemas, the number of partitions and the keys. Also check that it is the topic you mean. The [catalog ID](../design/PROTOCOL.md#catalog-id-for-a-pinned-topic) covers the schemas but not the name of the topic.
2. Stop every publisher to the old topic, in all pods. Wait for the open receipts, and find out what became of the `UNKNOWN` ones.
3. Note the end of each partition of the old topic, and wait until its readers have got there.
4. Switch all publishers, check that events arrive in the new topic, and go on.
5. Keep the old topic until you no longer need the way back.

If a publisher cannot be stopped or a receipt stays unknown, do not switch yet. Do not write to both topics automatically. For a subscription, also decide where the new group starts in every partition, and change a [lag scaler](../design/SCALING.md) at the same time.

## Another cluster

Most of the work is outside Pillion: the copied events, the positions of the groups, the registry IDs, the permissions and the partition of each key.

- A group with the same name has no positions in the other cluster.
- A copied event without Pillion's headers [gets a new identity](../evidence/foreign-events.md). A handler cannot recognize it as a repeat.
- On Confluent Cloud, look at [Cluster Linking](https://docs.confluent.io/cloud/current/multi-cloud/cluster-linking/migrate-cc.html) and [Schema Linking](https://docs.confluent.io/cloud/current/sr/schema-linking.html) first.
- Stop the writers, and check that events and positions have arrived, before you switch. Decide beforehand what happens to new events if you have to go back.
