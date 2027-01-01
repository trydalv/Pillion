# First run on Kubernetes

1 January 2027 · [Test application](../../bench/pilot/README.md) · [Tests at work](../operations/WORK-TESTS.md)

**Result.** Pillion works as a native sidecar on a real Kubernetes cluster. In every test below, no event went missing and no key ended up in the wrong order.

This was a rehearsal of the tests at work, without an account. It used Kubernetes 1.34.0 in kind 0.30.0, on one Linux machine with 4 CPUs, and one Kafka broker in the same cluster. A native Kafka client read the same events each time, as an independent check.

## Results

| Test | What happened |
| --- | --- |
| 30,000 events at 1,000 per second, order per key | All arrived once, in both clients |
| 10,000 events with strict order | All arrived once. Every partition was in order. |
| 5,000 events from the native client, and both schema versions | All arrived, with the right contents. Every key was always in the same partition. |
| Events of 1,000,000 and 1,100,000 bytes, and 100 without a value | The large one was `REJECTED`. The rest arrived. |
| A schema version that was not configured | The subscription stopped and named the schema ID. After the repair, all 300 events arrived. |
| The handler failed for one event | It was tried three times, and then the application was started again until the repair. All 3,000 events arrived, and 164 came twice. |
| The same with `OnFailure` set to `wait` | The application was not restarted. It continued after the repair. 82 of 1,000 came twice. |
| One event rejected, with quarantine | That event was in the quarantine topic. The other 1,999 arrived. |
| The mode for a real topic | Both clients read the same 124,826 events, with the same contents |

One run published 200 events per second through all of this:

- the consumer's pod deleted, first normally and then by force
- two consumers, then three, two and one
- both sidecars killed
- Kafka frozen for 10 seconds, and then for 2 minutes

In both clients, 70,803 events arrived, and none came twice. There were 189 receipts with `UNKNOWN`. Of those events, 20 had arrived and 169 had not. Nothing that said `PUBLISHED` was missing. Publishing and consuming went on without help after each step.

Kubernetes also showed two things that the tests with Docker cannot: a pod with a sidecar ends within seconds when it is deleted, and the sidecar is started again on its own if it is killed.

A Schema Registry returned both schemas of the test application exactly as they were registered, which the sidecar insists on.

## Limits

- No Confluent Cloud, sign-in, Argo CD, KEDA or Prometheus took part. The [Confluent template](../../deployment/confluent/README.md) was only rendered.
- Everything ran on one machine, so the times say little about a real cluster.
- Freezing Kafka is not the same as losing the network.
- Each test ran once.
- The tests were started by hand with the commands in the guide. Since then, the automatic checks repeat the most important ones in a [short rehearsal](../../bench/pilot/rehearse.sh) for every change to the code.
