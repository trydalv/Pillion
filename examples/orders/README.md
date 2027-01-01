# Your first hour with Pillion

This small Kotlin application publishes three orders and handles them. Kafka and Pillion run in Docker, and the application runs on your computer. You need Docker, and JDK 21 with an editor such as IntelliJ IDEA. No Kafka account is needed.

## Run it

1. Get this folder, for example with the whole repository:

   ```bash
   git clone https://github.com/trydalv/Pillion.git
   ```

   ```bash
   cd Pillion/examples/orders
   ```

2. Start Kafka and Pillion. The first time takes a while, because the image of Kafka is large.

   ```bash
   docker compose up -d --wait
   ```

3. Open the folder in your editor and run `main` in [`Orders.kt`](src/main/kotlin/Orders.kt). With Gradle 8.13 or later installed, this does the same:

   ```bash
   gradle -q run
   ```

You should see something like this:

```text
PUBLISHED order-ed477ad2-20c8-42b9-a226-0e3d24648f72-created
PUBLISHED order-e850a533-9ff7-4602-a51a-472e4b5dda87-created
PUBLISHED order-4e08338d-eb61-444a-839d-f1074cae345b-created
Handled Order(id=order-ed477ad2-20c8-42b9-a226-0e3d24648f72, total=100)
Handled Order(id=order-4e08338d-eb61-444a-839d-f1074cae345b, total=300)
Handled Order(id=order-e850a533-9ff7-4602-a51a-472e4b5dda87, total=200)
```

The orders are handled in another sequence than they were published. That is right: this subscription keeps the order only for events with the same key, and each order has its own. The application asks for that with `EventOrder.KEY`, and stops if `sidecar.json` says something else.

## What is in the folder

| File | What it does |
| --- | --- |
| [`Orders.kt`](src/main/kotlin/Orders.kt) | The application. It knows the names `orders` and `billing`, but no Kafka topic, consumer group or password. |
| [`sidecar.json`](sidecar.json) | Connects those names to a topic and a consumer group, and sets the order |
| [`order.avsc`](order.avsc) | The Avro schema, which both sides use |
| [`compose.yaml`](compose.yaml) | Starts Kafka and Pillion |

## Try what happens when something goes wrong

**A handler fails.** Put this at the start of the handler and run the application again:

```kotlin
if (event.value?.total == 200L) error("the card was declined")
```

The other orders are handled. This one is tried three times, and then the application gets an exception that names the event and has yours as its cause:

```text
pillion.HandlerFailed: Subscription billing stopped: the event at partition 2 offset 1 failed 3 times
```

The log of the sidecar shows each attempt:

```bash
docker compose logs pillion
```

Remove the line and run it again. The order that failed is handled as well, because nothing was lost.

**Kafka is gone.** Stop it and run the application again:

```bash
docker compose stop kafka
```

After 20 to 30 seconds the receipt says `UNKNOWN` instead of `PUBLISHED`, because nobody can tell whether Kafka has the event, and the application stops. `docker compose up -d --wait` brings Kafka back. Then run the application again. Sometimes it also handles the order with the unknown receipt, because the sidecar could still send it. A service therefore keeps the ID when it sends such an event again.

## Change the schema

Pillion compares the schema of the application with its own, so that both always mean the same. After a change in `order.avsc`, put its new checksum into `WriterSHA256` in `sidecar.json`. This prints it on a Mac. On Linux the command is `sha256sum`, and in PowerShell `Get-FileHash`.

```bash
shasum -a 256 order.avsc
```

Then start again with an empty Kafka, because the events from before have the old schema:

```bash
docker compose down -v
```

```bash
docker compose up -d --wait
```

With the wrong checksum, the application stops with `catalog mismatch`. On Confluent Cloud, the sidecar checks the schemas against the registry instead.

## Clean up

This removes the containers and all events:

```bash
docker compose down -v
```

## Go on

- [The Kotlin SDK](../../sdk/README.md): receipts, failing handlers, batches and order
- [The settings of the sidecar](../../engine/README.md#run-a-local-process)
- [The template for Kubernetes and Confluent Cloud](../../deployment/confluent/README.md)
- [What Pillion cannot do yet](../../README.md#what-it-cannot-do-yet)

`OpenToNetwork` in `sidecar.json` is only for a development computer. In a pod, the application and the sidecar share `127.0.0.1`, and nothing else can reach it.
