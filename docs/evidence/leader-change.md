# Carrying on sooner after a broker failure

1 January 2027 · [Earlier broker tests](coordinator-loss.md) · Raw results: [settings](data/leader-change.csv), [both versions](data/leader-change-versions.csv), [load test](data/leader-change-load.csv)

**Decision.** The sidecar now notices sooner that a broker is gone and finds its replacement sooner. With a frozen broker, publishing pauses for 8 to 10 seconds instead of 20 to 50.

Every partition has one broker that leads it. When that broker fails, Kafka chooses another one, and the sidecar has to find out which. Three things change:

- **Ask more often.** The sidecar asks for the new leader at most every second, instead of every five.
- **Wait less for an answer.** A broker has 5 seconds to store a batch. After 3 more without an answer, the sidecar gives up on the connection. Before, that took 20 seconds.
- **Remember who is silent.** For 5 seconds after that, the sidecar does not connect to that broker again and asks the others. Before, it often asked the silent broker for its own replacement.

## How we found it

The `recovery` check failed once on GitHub on 1 January. It kills a broker and expects a confirmation for every event. One batch came back as `UNKNOWN`.

Its log shows that another broker had taken over within 13 seconds. The sidecar did not know. It had asked right after the failure and then every five seconds. The fourth question came after 15 seconds, when the time limit for an event was over.

That limit applies only if the client knows that the broker has not stored the event. If the broker just goes silent, the client keeps the event and waits. So the same weakness had two faces: some events became `UNKNOWN`, and others were confirmed very late.

## Results

We ran the old and the new version side by side against three real brokers, and broke each broker once per fault. Each number is the longest wait of one publisher. There were 24 publishers per version and fault.

| What happened | Before: typical (longest) | Now: typical (longest) |
| --- | ---: | ---: |
| The leader froze but kept its connections open | 20.0 s (50.0 s) | **8.3 s (10.3 s)** |
| The leader was killed | 10.5 s (15.5 s) | **10.0 s (11.3 s)** |
| A broker with a copy froze | 5.5 s (6.0 s) | 5.5 s (6.0 s) |

Kafka itself needed between 5 and 11 seconds to choose a new leader, and no client can be faster than that. That is why a killed leader shows a smaller difference: it depends on how the questions happen to fall. All events were confirmed in the end.

The third row matters because the sidecar now waits less. A healthy leader that waits for a frozen copy must not be given up too early, and it is not.

### With the whole sidecar

The [load test](coordinator-loss.md#results-with-both-changes) ran three times per case with the packaged SDK, 512 MiB and 1 CPU.

| Case | Before | Now |
| --- | ---: | ---: |
| Broker killed while publishing | 7.7 to 8.3 s | **5.3 to 5.6 s** |
| Coordinator killed while consuming, median | 13.9 s | **7.4 s** (7.2 to 13.5 s) |
| Another broker killed while consuming, median | 7.7 s | **5.7 s** (5.3 to 8.9 s) |

Nothing was missing or repeated in these nine runs, and no receipt was unknown. With the 15 earlier runs, that makes 24. The sidecar used at most 150 MiB. The earlier numbers come from another day, so read small differences with care.

### Which setting does what

An earlier experiment killed each broker twice, with four publishers per group of settings. Asking every second brought the median from 10.3 to 6.7 seconds. Giving up sooner on a new connection made no difference on its own.

## Safety checks

- **A new leader after six seconds**, on simulated Kafka: publishing goes on after 6.0 seconds. Without the change it takes 10.0, and the test fails.
- **A silent leader**, on simulated Kafka: all ten publishers go on after 8.0 to 8.3 seconds. Without the memory of silent brokers, four of them took 20 to 32 seconds, and the test fails.
- **A subscription that ends** must not make healthy brokers look silent, because all streams share that memory. The first version got this wrong. A test now covers it.
- **Certificates** are still checked. A wrong name or an unknown certificate is refused.
- The full engine tests and the [recovery test](M6-local.md) on real brokers pass.

## Limits

- One machine ran all brokers and clients. The brokers noticed a failure after six seconds, instead of Kafka's default of nine. Real clusters can take longer.
- If a new leader takes longer than about 15 seconds, receipts can still be `UNKNOWN`. That is the honest answer, because nobody knows. [What to do then](../../sdk/README.md#publish-events).
- A healthy broker that needs more than 8 seconds for a batch is now given up sooner. The client sends the batch again, and Kafka drops the copy.
- The single failure on GitHub cannot be repeated exactly. Its log and these tests show the same cause.
