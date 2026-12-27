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
- Both output records/s and p50/p95/p99 in microseconds. The default cold single runs measure different work. Do not subtract one from the other or report them as production capacity. See the [experiment plan](../docs/VERIFICATION.md).

Offline encoder check with Go 1.23 or newer from `bench/fixture`:

```powershell
go test -v -bench . -benchmem .
go vet .
```
