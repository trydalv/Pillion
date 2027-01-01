# Overnight with two sidecars

1 January 2027 · [How to run it](../../bench/perf/README.md#overnight-test) · [Every fault](data/overnight.csv)

**Result.** Two pods handled **5,039,616 events** in seven hours while something failed about once a minute. No event was lost, changed or out of order within its key.

## Setup

Each pod had its own sidecar and application. They shared one topic with 12 partitions on three Kafka brokers, with order per key and 200 new events per second. Every handler published a result before its event was done. An independent Kafka client read all the results and checked them against what it had sent.

One application ran its handlers on one thread, the other on eight.

## Faults

The script stopped something 429 times and waited each time until the applications had caught up.

| Fault | Times | Typical time until caught up | Longest |
| --- | ---: | ---: | ---: |
| Application killed | 54 | 8 s | 9 s |
| Application restarted | 54 | 8 s | 8 s |
| Sidecar restarted | 53 | 9 s | 9 s |
| Sidecar killed | 53 | 15 s | 19 s |
| Application and sidecar killed together | 54 | 18 s | 28 s |
| Application frozen for 25 s | 54 | 33 s | 33 s |
| Sidecar frozen for 25 s | 53 | 33 s | 33 s |
| Broker killed, back after 20 s | 54 | 47 s | 48 s |

The times start with the fault and include the way the script measures: at least eight seconds, and for a broker also the wait until its copies are complete. So 8 s means that there was no delay to see.

- **Failing events.** One event in a hundred failed once and was tried again. Another 50 events failed three times in a row. Each one stopped its application as intended, and was handled after the restart.
- **Repeats.** 290 events, about 1 in 17,000, were handled twice. This is expected when something stops between handling an event and saving the position.
- **Overlap.** Two events with the same key never ran at the same time within an application.
- **Memory.** The second sidecar was never restarted. It used 25 MiB at the start and 26 MiB at the end, with 27 MiB as the highest value.

## Is the check able to fail?

Yes. In a trial, the sender skipped one event on purpose. The test stopped and named the key and the missing event.

## Limits

- Everything ran on one machine with 4 CPU cores. Real networks fail in other ways.
- 200 events per second is a light load. The [benchmarks](benchmark-comparison.md) cover speed.
- Faults came one at a time, except that an application and its sidecar were also killed together.
- Seven hours do not show a leak that takes weeks.
- It ran without Confluent Cloud, login or encryption to Kafka. The [pilot](../project/MILESTONES.md#before-the-pilot) has to cover those.
