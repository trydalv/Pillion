# M6 failure recovery evidence

The [recovery runbook](../operations/RECOVERY.md) describes configuration, operating limits, alert templates and the authorized replay process. This work is in the project checkout alongside M3–M5.

## Offline and loopback results

Windows, Go 1.27.5. From `engine/`, `go test -count=1 ./...` and `go vet ./...` passed. Tests gated on Docker or the simulator skip by default. Independent tests covered the three-attempt budget, a blocked head with another partition still advancing, stale results, a failed quarantine producer, first-failure age warnings, malformed result batches, both Kafka offset response layouts, a cooldown and conflicting replay inputs. The M5 worker and preflight manifests rendered with the same updated ConfigMap. The M6 Compose file passed `docker compose config` with a temporary project ID.

Run `go run .` from `engine/simulator/` with Go 1.26 or later. This separate module hosts three loopback kfake brokers. It runs the actual sidecar delivery code and gRPC clients in the engine module, moving the simulated leader after the first 500 confirmed records. The child sidecar sessions use a shorter 12-second timeout on this path. The broker is simulated and all test application and sidecar process kills are real. No external broker or Docker engine is involved.

### Four-second publication window

The run with explicit broker offset checks completed in 28.41 seconds. There were 3,900 confirmed publications, 3,899 successfully processed source records and one unique quarantined position. An independent direct reader checked every source ID against its position. No records were missing.

| Injection | Observed result |
| --- | --- |
| Ordered failure three times | Same head retried, no commit |
| Five rejections in one result frame | Cooldown triggered, immediate reopen refused, no commit or mass quarantine |
| Kill application after the synthetic effect, before ACK | Original event returned on reconnect |
| Kill sidecar after successful ACK, before group commit | Third attempt of the same identity, exactly one exclusive file creation |
| Kill sidecar after quarantine acknowledgement, before commit | Group checkpoint remained at offset 1. Recovery created a second quarantine copy for that position |
| Isolated recovery target | One replay verified with the original identity and writer. The two quarantine copies matched original bytes, timestamp and header order |
| Group with no checkpoint and stop policy | Explicit failed precondition |

The final group offset equaled the confirmed count. Duplicate counts apply to the injected cases, not to steady-state delivery. One synthetic file creation demonstrates idempotency for a single identity. It does not establish transactional behavior for an application's storage system.

### Sixty-second publication window

With `M6_SECONDS=60`, the simulator confirmed 57,700 publications in 60.03 seconds. The full run took 84.69 seconds. All source records were accounted for, with 57,699 processed normally and one unique record quarantined. Two matching quarantine copies produced one targeted replay. The ordered failure, outage, checkpoint, application kill and two sidecar kill checks passed again. The test deliberately paced publication and does not establish maximum throughput or real broker failover.

## Real broker failover on 2026-12-29

Working tree based on `dbcc9b1`. From the project root run `.\engine\recovery.ps1` with Docker Desktop. Project `m6-c8145e06adcc` finished with exit 0 under the Linux Go race detector. TestM6Recovery took 125.23 seconds. This run predates the M7 instrumentation.

Three brokers hosted single-partition test topics with replication factor 3 and minimum ISR 2. The script killed leader 1 during publication. Broker 2 took over with brokers 2 and 3 in sync. Broker 1 restarted after the outage. The test confirmed 11,300 publications over 30.09 seconds, processed 11,299 normally and accounted for one unique quarantined record. Two quarantine copies led to one targeted replay. Zero missing records.

The ordered case stopped after three attempts. Five outage rejections produced no unsafe commits. One application kill and two sidecar kills produced three attempts with one synthetic effect. This exercises at-least-once recovery. Deduplicate quarantine copies by subscription, group, topic, partition and offset before replay. Compare the original bytes and reject conflicting copies.

The script records `compose.log`, `tests.log` and `exit` under `engine/build/<project>/` and tears down the disposable stack. These logs are ignored. A short single-partition failure run does not qualify throughput, full ISR catch-up, multi-pod resource stability or every failure mode.

### Repeat with M7 changes

On the same date, `.\engine\recovery.ps1` in `m6-49b1c6fc461b` passed under the Linux race detector with the updated engine. Leader 2 took over again. TestM6Recovery took 124.81 seconds. In 30.01 seconds of publication, 14,400 records were confirmed. Of those, 14,399 were processed normally, one unique quarantine had two copies, one was replayed and zero were missing. The ordered, outage and kill checks matched the first run. Differences in confirmed counts across these short, deliberately disrupted windows are not a throughput comparison.

### Repeat after the dependency updates

The [Go 1.27.5 Docker rerun](dependency-checks.md#docker-verification-after-the-upgrades) reconciled 14,300 records with zero missing. The packaged Kotlin SDK also passed a separate integration run.

## Open gates

Before pilot sign-off, verify prolonged memory behavior, loss of retained data, notification routing, actual operator replay authorization, dependencies and credentials in staging, and a sustained multi-pod soak. The earlier [M3 tests](M3-local.md) cover real single-broker Kafka and handoff but predate the new recovery policies.
