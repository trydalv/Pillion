# M1 local smoke tests

On Windows run `./smoke.ps1` from this directory to execute the sequence below and write a local `smoke.log` transcript. The script leaves the stack running for further measurements. Run from this directory with Docker Desktop running Linux containers and Compose v2. First build downloads images, Go modules and JVM dependencies. No work credentials, host JDK, exposed ports or cloud services. Run one native test at a time on this isolated stack.

```powershell
docker compose --profile run config -q
docker compose build bench
docker compose run --rm --no-deps bench loop
docker compose up -d --wait kafka registry
docker compose run --rm bench native
```

Run `./smoke.ps1 -Measure` for one warm-up and three measured rounds of 100,000 records per path. The JVM reuses Kafka clients or a gRPC channel across rounds, opening a fresh stream per echo round. Review `loop-results.log` and `native-results.log` before rerunning as each run replaces those files. Ignore warm-up rows when comparing samples. These are repeated bursts, not sustained traffic. For manual Compose runs set `-e WARMUPS=1 -e RUNS=3` before the service name.

Try a larger sample or compare loopback batching. BATCH applies only to loopback. Both modes verify a pre-generated Avro corpus before timing. Any mismatch or timeout should exit nonzero.

```powershell
docker compose run --rm --no-deps -e COUNT=100000 -e SIZE=512 -e BATCH=1 bench loop
docker compose run --rm --no-deps -e COUNT=100000 -e SIZE=512 -e BATCH=64 bench loop
docker compose run --rm -e COUNT=100000 -e SIZE=512 bench native
docker compose logs --tail 100 kafka registry
docker compose down
```

Default 10,000 records of 256 Avro bytes, 64 records per loopback frame. Limit corpus to 256 MiB, sizes 128–4096, batches 1–1024 and at most 2,000,000 datum bytes per frame. Large runs need memory for verification and in-flight copies. The single broker is disposable. Use `docker compose down -v` only to discard this project's test volumes.

- **loop** runs Kotlin and Go in one container sharing loopback. It checks every echoed byte on a bidirectional gRPC stream with up to eight outstanding frames. Reported latency includes frame assembly after submission and echoed payload verification. This is a transport test, not a Kafka receipt.
- **native** creates the local six-partition `sidecar-m1` topic, registers the synthetic schema, adds a five-byte Confluent prefix, records initial partition ends, publishes asynchronously and then drains and verifies the new range. Keys cycle over 1024 values. The first report measures Kafka confirmation. The second includes drain and verification after the entire publish phase. Manual assignment isolates this smoke test from group management. No offset commits or concurrent steady-state consumer yet.
- Both output records/s and p50/p95/p99 in microseconds. The default cold single runs measure different work. Do not subtract one from the other or report them as production capacity. See the [experiment plan](../docs/project/VERIFICATION.md).

Offline encoder check with Go 1.23 or newer from `bench/fixture`:

```powershell
go test -v -bench . -benchmem .
go vet .
```

## Producer comparison

Run `./smoke.ps1 -Compare` in PowerShell. It enables measurement mode and runs six paths serially, replacing the previous local result logs. The original measured counters are preserved under [M1 evidence](../docs/evidence/M1-local.md). Allow room for about 0.55 GB of extra broker data per comparison before retention and segment cleanup.

- Echo is a transport sanity check. Native uses the Kotlin Kafka producer. Both Go clients (franz-go and confluent-kafka-go) then run directly and behind a Kotlin-to-Go streaming RPC. Each produces to the same disposable topic, verified by the same Kotlin consumer after flush or final receipt. A failure aborts the experiment.
- Direct mode reads the Go corpus before timing and returns aggregate statistics via a control RPC. Streaming mode includes Kotlin frame construction, Avro bytes crossing loopback, Go framing and ordered batch confirmations. The difference includes receipt granularity and runtime effects. It does not isolate raw network latency. Keys and schema framing are synthetic. No production credentials are involved.
- All producer paths now bound unconfirmed work to 8,192 records with 5 ms linger, 16 KiB target Kafka batches, no compression and idempotent writes. Per-record latency excludes admission waits. Compare against the Kotlin result from the same run since the original baseline had no explicit window. Direct results report publication only. The subsequent drain still verifies every record.
- This is a producer experiment. Kafka consumption by the Go clients, sustained rates, resource measurements, skew and fault handling remain separate work.

## Paced publication with a concurrent consumer

Run `./smoke.ps1 -Paced` with Docker Desktop in Linux container mode. This builds the latest harness and runs native Kotlin and both gRPC producers at 50,000 and 100,000 records/s. Each combination has one warm-up and three measured rounds of 500,000 records at 256 Avro bytes each. Plan for several minutes and roughly 3.5 GB of additional broker data plus build and storage overhead. Leave the stack idle during the comparison. Result logs are named by client and target rate. The single broker is disposable. Use `docker compose down -v` only if you intend to discard the benchmark data.

Both paths release groups of 64 against the same absolute schedule. The 8,192-record producer window still applies. A Kotlin reader checks keys, schema, IDs and payloads concurrently. The publisher alone runs on a background thread. The consumer stays on the original thread. The `confirm` path ends at publication completion and `concurrent` ends when the last payload has been verified. Percentiles include delay since each record was scheduled, including queueing, admission and batch assembly. Compare them within this experiment. The prior burst measurements started after admission.

`peak_scheduled_outstanding` samples scheduled records minus verified records just after each poll, before verifying its contents. This includes producer backlog and buffered work, so it is distinct from broker lag. The rates are experimental inputs. Five to ten seconds per round cannot establish sustained production capacity. Go consumer behaviour and resource cost still require separate tests.

## Streaming read and write comparison

Run `./smoke.ps1 -FullPath` from this directory. This repeats the paced workload with native Kotlin as the control. For the two Go paths the matching Go consumer now reads Kafka and streams keys and framed Avro values back to Kotlin in groups of 64. The Kotlin client supplies initial offsets, checks broker end offsets and verifies all data. The test uses one manually assigned stream per container across warm-up and samples, with a partial final frame per round. It does not exercise group membership, application ACKs, rebalances or commits. Run only one benchmark at a time.

The six files named `full-*-results.log` include cgroup v2 CPU microseconds per round and lifetime peak container memory in bytes where available (-1 otherwise). These include JVM, Go, test data and verifier costs. They exclude the broker and registry. This cannot establish the standalone sidecar memory requirement. Use the same time and disk allowance as for the paced run (about 3.5 GB of new topic data).

## High-rate diagnostic

Run `./smoke.ps1 -Diagnose` to investigate the [M1 full-path results](../docs/evidence/M1-local.md). Allow about 2.3 GB of additional broker data and several minutes including the build. A native Kotlin control runs first. The next three trials repeat the franz-go full path at 100,000 records/s. Publishing stays at 64 records per frame. Read frames change from 64 to 256 and back to 64 to expose run-order variation. Each new container uses one warm-up and three measured rounds of 500,000 records. Keep other workloads steady.

Each non-native `diagnose-*-results.log` records schedule-to-admission p99 (pacing, frame fill and credit waits) and admission-to-verification p99 (serialization, both gRPC directions, Kafka and verification). The timestamp separating the two is taken immediately before building a publish frame. Percentiles cannot be added or subtracted to derive another percentile. Compare each with the existing scheduled-to-verified p99. Larger read frames may reduce per-frame work but take longer to fill.

Go CPU microseconds per round and lifetime high-water RSS in KiB come from the Go process running inside the same Linux container. A missing counter is -1. These measurements include both Go clients in a single process and do not include the separate JVM. Keep the full container counters for comparison. A single run cannot establish production resource limits.

The updated runner also records per-frame lateness after pacing, time waiting to obtain publisher credits and time in the gRPC submission call (local enqueue, not delivery). The sender records elapsed totals for credit waits and submission, and the JVM reports aggregate collector time in milliseconds. Collector time is not a precise measure of application pauses. Check the native control, sender totals and admission-to-verification latency together. A long schedule delay can build over many short waits.

## Consumer group scaling

Run from this directory with Docker Desktop on Linux containers. Keep the local broker idle apart from this test. The full command uses 1, 2, 4 and 6 replicas and an optional crash trial. For a smaller machine start with `./scale.ps1 -Replicas 1,2 -Rate 50000`.

~~~powershell
.\scale.ps1 -IncludeCrash
~~~

The overlay uses the existing Compose project, Kafka and Schema Registry. It builds the benchmark image and creates one fresh 12-partition local topic and group per trial. There are no cloud endpoints or Kubernetes calls. Allow several minutes, at least 1 GB of broker storage plus build space and enough RAM for seven JVMs, six Go processes and the broker stack. Each worker runs a Kotlin verifier and a Go sidecar inside one container. The independent Kotlin producer explicitly assigns 480,000 deterministic Avro records evenly across 12 partitions. Each trial waits for stable assignment before publishing, then waits for committed offsets to reach 40,000 on each partition.

The worker sends a single poll of up to 1,024 records to the verifier at a time. The verifier records IDs and timestamps and returns an ACK. Only then does the worker commit that batch. This intentionally conservative commit cadence differs from the earlier manual assignment tests. The crash trial deliberately exits one of four disposable workers after logging work but before ACK. It requires three surviving members, replayed records and no omissions. The test volume is a local observation tool, not transactional application storage. Results do not establish host crash durability.

Read `scale-<run>.log` for assignments, attempts by worker, first-delivery p50/p99, verified rate, duplicates, observed time to final commit and time from injected crash to last duplicate. Delivery times use the shared Docker VM clock in milliseconds, including producer delay. Lag is sampled only after the producer flushes. These short tests measure group behaviour and recovery. KEDA itself is exercised separately in Kubernetes as described in [scaling](../docs/design/SCALING.md).

The script stops and removes its own test worker containers after each trial. The local Kafka and registry stay up. Topics, test groups and the small result volume are retained. If a run is interrupted, inspect existing workers before restarting. Do not run multiple scaling scripts against this Compose project simultaneously.
