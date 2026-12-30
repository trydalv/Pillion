# Mixed Avro versions, rollback and partition placement

This fixture exercises the [packaged SDK](../../sdk/sample/src/main/kotlin/Compatibility.kt) and an [independent JVM client](../../bench/src/main/kotlin/Compatibility.kt) against one disposable Kafka topic. The JVM client runs in the benchmark process with Apache Kafka clients 3.9.1 and Apache Avro 1.12.0. It uses byte-array serializers, constructs the five-byte Avro prefix itself and reads broker records directly. The application and SDK use a separate classpath without the Kafka client.

## Local result

Docker project `m4-a307a14238` passed all five phases on 29 December 2026 in the working tree based on `5e9a696`. The old reader could resume with the expanded catalog. Reverting the catalog as well stopped processing at the first unsupported writer.

| Check | Observed result |
| --- | --- |
| Native and SDK publications | 258 visible records, 129 pairs, including two keyed tombstones |
| Partition placement | All 127 non-null key pairs matched across seven partitions. The 34 distinct keys included empty, binary and UTF-8 values. |
| Transaction control | The uncommitted reader saw the one aborted event. Committed readers excluded it. |
| Consumer progress | All seven committed positions matched the last visible offset plus one in each partition. |
| Restart regression | Graceful recovery took 8.289 s and forced recovery took 45.124 s. Two attempts at the interrupted event produced one effect. |

The exported SDK passed `./sdk/verify.ps1`. The dependency checks matched eight SDK and 38 Go entries. No Kafka dependency was added to the application or SDK.

On 30 December 2026, `go -C engine/simulator run .` independently checked the [rollback checkpoints](../../engine/rollback_test.go). It forced one record per writer version into each partition. All seven committed positions were 1 after the first version, remained 1 during the unsupported rollback and advanced to 2 after restoring both writer pins. The same run accounted for all 3,900 recovery records. Engine tests and vet passed.

## Reproduce

From the checkout root with Docker Desktop running Linux containers, run

```powershell
.\sdk\test.ps1
Select-String -Path sdk/build/test.log -Pattern 'COMPAT_PHASE_OK|JVM_CONTROL_OK|PARTITION_OK|M4_SDK_OK'
```

The script creates a fresh seven-partition `compat-transfers` topic. It uses one consumer group, `compat-ledger`, across all five application phases. It never resets the offsets. The original single-partition SDK and restart tests run on their own topic and groups.

## What each phase checks

| Phase | Setup | Required observation |
| --- | --- | --- |
| Upgrade | Native JVM publishes 64 version 1 records. The sidecar knows both writers and the application reads with version 2. | All 64 records retain number and amount. The new currency field uses the reader default `NOK`. |
| Missing pin | The JVM aborts one transaction, then commits 64 version 2 records and a keyed tombstone. An old application knows only the version 1 writer. | The expanded sidecar rejects the catalog during open. No business handler runs. |
| Old pair | Restart the sidecar with the [original writer set](../../sdk/fixtures/original.json) and open a matching version 1 client. | The handshake succeeds, then the unknown retained writer blocks delivery. No handler runs. |
| Rollback | Restart with the [expanded writer set](../../sdk/fixtures/expanded.json). Run the old reader with both writer definitions. | The original group still receives all 64 newer records and the tombstone. The old reader sees number and amount and omits currency. The aborted event stays hidden. |
| Resume | Restore the newer reader. Publish the matching 129 events through the SDK. | The SDK reads exactly the 129 new events. An independent JVM reader reconciles records, metadata and the group's final positions. |

The old and expanded configurations use the same engine binary. The application changes its reader schema and available writer definitions between JVM invocations. This isolates reader and catalog compatibility. Separate released application and sidecar images still need a rollout and rollback rehearsal.

## Independent checks

The two publishers use the same event IDs and different sources. The verifier pairs each ID across sources and rejects duplicate identities. It compares raw keys, Avro framing, datum bytes and three repeated headers whose values are null, empty and binary. Both native reader schemas decode every non-null value. The tombstone must remain a null Kafka value.

Of 129 pairs, 127 have non-null keys, including empty byte arrays, UTF-8, binary and repeated keys. Those pairs must land on identical partitions under both clients' default partitioners. The two null-key pairs must preserve null keys. Their partition numbers may differ. The verifier requires coverage of every partition and compares the group's committed next offset with the last visible record offset plus one in each partition. It checks one aborted record using a separate uncommitted read.

## Rollback decision

Deploy readers with the complete retained writer set before enabling a new writer. Keep that set during an application rollback. Confirm that projecting away new fields is safe for the application. The old transfer reader discards currency, which can change business meaning even when decoding succeeds. If the old application requires a field it cannot interpret, stop the rollout and repair the reader. Never reset the group past incompatible records.

Before pilot admission repeat with the actual producer's serializer, configured partitioner, schema registry mappings, retained identities, key encoding and partition count. These local fixtures use synthetic registry IDs, one broker, default partitioners and no schema references.
