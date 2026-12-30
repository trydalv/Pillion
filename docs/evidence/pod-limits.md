# Load test at the pod limits

30 December 2026 · [Reproduction](../../bench/perf/README.md#load-test-at-the-deployment-limits) · [Before](data/pod-limits-before.csv) and [after](data/pod-limits-after.csv) the change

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

## After the change

The release build with the new defaults and the template's `GOMEMLIMIT`:

| Case | Result, three runs |
| --- | --- |
| Typical | Peak 115 MiB. Backlog cleared in a median of 10.8 s, compared with 16.4 s before |
| Large | Peak 169 MiB |
| Extreme | Peak 239 MiB, no kills |
| Coordinator killed for about 15 seconds | Median pause 24.4 s, range 21.1 to 25.4 s |
| Another broker killed for about 15 seconds | Median pause 12.7 s, range 8.8 to 13.1 s |

All 15 runs passed with no missing records. Each broker failure redelivered at most four. The sidecar logged every loss and resume. The logged pause was within a second of the measured one when the coordinator failed. It read about three seconds short for other brokers, because the log starts at the failed commit.

## Causes

- **Memory.** The client decompresses a whole broker response at once. A response of up to 4 MiB can expand many times over. The earlier limit of 2 MiB per partition did little to bound that.
- **Pause.** The sidecar closes its consumer when a commit or fetch fails. Its request to leave the group goes to the dead coordinator. The new coordinator then waits for the old member's session to expire before it assigns partitions again. A killed sidecar causes the same wait.

## Trade-offs

- Smaller fetches cost more broker requests during catch-up. A broker still returns one whole batch if it exceeds the limit.
- A sidecar cut off from Kafka for more than 12 seconds loses its partitions. The client heartbeats every three seconds.
- Most of the remaining pause needs a consumer that survives a broker failure. That is [now done](coordinator-loss.md).
- The test covers consuming. [Publishing](publish-limits.md) is measured separately.
