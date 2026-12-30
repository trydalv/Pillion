# Load test at the pod limits

30 December 2026 · [Reproduction](../../bench/perf/README.md#load-test-at-the-deployment-limits) · [Before the change](pod-limits-before.csv)

**Decision.** Fetch at most 256 KiB per partition, set `GOMEMLIMIT` to 400 MiB in the deployment template and use a 12 second group session. The earlier settings ran out of memory on extremely compressible messages and paused for about a minute when a broker failed.

The release sidecar and packaged Kotlin SDK consumed synthetic messages from three disposable brokers on one Linux host. The sidecar had 1 CPU and 512 MiB. Each result covers three runs. These are not production limits.

## Before the change

| Case | Peak process memory, highest | Outcome |
| --- | ---: | --- |
| Typical, 16 KiB, compressed about 7 times | 268 MiB | Passed |
| Large, 128 KiB, about 8 times | 363 MiB | Passed |
| Extreme, 16 KiB, about 27 times | Over 512 MiB | Killed in all three runs |
| Extreme with `GOMEMLIMIT=400MiB` | 423 MiB | Passed |
| Extreme with 256 KiB fetches | 228 MiB | Passed |

Killing the group's coordinator for about 15 seconds paused delivery for a median of 58 seconds with the 45 second session and 25 seconds with a 12 second session. No records were missing in any completed run.

## Causes

- **Memory.** The client decompresses a whole broker response at once. A response of up to 4 MiB can expand many times over. The earlier limit of 2 MiB per partition did little to bound that.
- **Pause.** The sidecar closes its consumer when a commit or fetch fails. Its request to leave the group goes to the dead coordinator. The new coordinator then waits for the old member's session to expire before it assigns partitions again. A killed sidecar causes the same wait.

## Trade-offs

- Smaller fetches cost more broker requests during catch-up. A broker still returns one whole batch if it exceeds the limit.
- A sidecar cut off from Kafka for more than 12 seconds loses its partitions. The client heartbeats every three seconds.
- Most of the remaining pause needs a consumer that survives a broker failure. That is a larger change.
- The test covers consuming. Publishing under load remains open.
