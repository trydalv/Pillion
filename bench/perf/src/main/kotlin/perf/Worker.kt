package perf

import kotlinx.coroutines.*
import kotlinx.coroutines.flow.flow
import kotlinx.coroutines.sync.Semaphore
import org.apache.avro.generic.GenericData
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.ByteArraySerializer
import pillion.*
import java.io.File
import java.net.URI
import java.nio.ByteBuffer
import java.time.Duration
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLongArray
import java.util.concurrent.locks.LockSupport
import kotlin.random.Random

private const val broker = "kafka:29092"
private const val source = "urn:local:transfers"
private const val batch = 64
private val count = System.getenv("COUNT").toInt()
private val runs = System.getenv("RUNS").toInt()
private val rate = System.getenv("RATE").toLong()
private val partitions = System.getenv("PARTITIONS").toInt()
private val hot = System.getenv("HOT") == "1"
private val ordering = System.getenv("ORDERING")
private val ordered = ordering == "partition"
private val keyed = ordering == "key"
private val slowEvery = System.getenv("SLOW_EVERY").toInt()
private val slowMillis = System.getenv("SLOW_MS").toLong()
private fun delayed(i: Int) = slowEvery > 0 && (i + 1) % slowEvery == 0
// Places that publish one event at a time and wait for its receipt, or 0 for batches.
private val callers = System.getenv("CALLERS")?.toInt() ?: 0
// Events come one by one instead of in bursts of a whole batch.
private val even = System.getenv("EVEN") == "1"
// How long the SDK waits to fill a batch.
private val linger = System.getenv("LINGER_MS")?.toLong() ?: 1
// Keep sending without waiting for earlier events, or 0 to wait after each batch. The SDK
// uses this many streams. The native client needs only one producer for it.
private val streams = System.getenv("STREAMS")?.toInt() ?: 0
// The length of a text in every event, or 0 for the smallest events.
private val eventBytes = System.getenv("EVENT_BYTES")?.toInt() ?: 0
private val concurrency = System.getenv("CONCURRENCY").toInt()
private val partitionFetchKiB = System.getenv("PARTITION_FETCH_KIB").toInt()
private fun now() = System.nanoTime()
private fun key(id: Int) = if (hot) 0 else id % 256
private fun keyBytes(id: Int) = ByteBuffer.allocate(4).putInt(key(id)).array()

private data class Transfer(val number: Long, val amount: Long, val currency: String)
// Half of each text is random and half repeats, so that it compresses about as well as
// ordinary data. Many different texts, so that events do not compress each other away.
private val texts: List<String> = if (eventBytes == 0) listOf("EUR") else {
    val random = Random(7)
    val letters = ('a'..'z') + ('A'..'Z') + ('0'..'9')
    fun text(size: Int) = String(CharArray(size) { letters[random.nextInt(letters.size)] })
    val phrase = text(32)
    List(maxOf(61, 16_000_000 / eventBytes)) {
        buildString { while (length < eventBytes) append(text(32)).append(phrase) }.take(eventBytes)
    }
}
private fun value(id: Int) = Transfer(id.toLong(), 1000L + id, texts[id % texts.size])
private val codec = AvroCodec.fromSchemaJson<Transfer>("transfer/2",
    (1..2).associate { "transfer/$it" to File("fixtures/transfer-v$it.avsc").readText().trimEnd('\r', '\n') },
    { v, schema ->
        GenericData.Record(schema).apply {
            put("number", v.number)
            put("amount", v.amount)
            put("currency", v.currency)
        }
    }, { Transfer(it["number"] as Long, it["amount"] as Long, it["currency"].toString()) })

private fun consumer(group: String) = KafkaConsumer(mapOf(
    "bootstrap.servers" to broker, "group.id" to group, "enable.auto.commit" to "false",
    "auto.offset.reset" to "earliest", "isolation.level" to "read_committed", "max.poll.records" to "500"
), ByteArrayDeserializer(), ByteArrayDeserializer())

private typealias Record = ConsumerRecord<ByteArray, ByteArray>
private fun Record.header(name: String) = headers().headers(name).single().value().decodeToString()
private fun Record.datum(): ByteArray {
    val bytes = value()
    check(bytes.size >= 5 && bytes[0] == 0.toByte() && ByteBuffer.wrap(bytes, 1, 4).int == 42)
    return bytes.copyOfRange(5, bytes.size)
}

// Direct assignment reads the topic without joining the worker's group.
private class Audit(private val topic: String, group: String) : AutoCloseable {
    private val reader = consumer(group)
    private val parts = (0 until partitions).map { TopicPartition(topic, it) }.toSet()
    private val lastKey = IntArray(256) { -1 }
    init {
        reader.assign(parts)
        reader.seekToBeginning(parts)
        check(reader.endOffsets(parts).values.all { it == 0L }) { "Expected a fresh topic" }
    }
    fun verify(trial: Trial, marker: Boolean = false) {
        val base = if (marker) trial.base - 1 else trial.base
        val size = if (marker) trial.size + 1 else trial.size
        val lastCompletion = IntArray(if (keyed) lastKey.size else partitions) { -1 }
        val ends = reader.endOffsets(parts)
        val offsets = reader.committed(parts)
        for (p in parts) {
            check((offsets[p]?.offset() ?: 0L) == ends.getValue(p)) { "Uncommitted records in $p" }
        }
        val seen = BooleanArray(size)
        val deadline = now() + 60_000_000_000L
        while (parts.any { reader.position(it) < ends.getValue(it) }) {
            check(now() < deadline) { "Audit timed out" }
            for (r in reader.poll(Duration.ofMillis(200))) {
                val id = r.header("sidecar.event-id").toInt()
                val i = id - base
                check(i in seen.indices && !seen[i]) { "Duplicate or unexpected Kafka record" }
                seen[i] = true
                check(r.header("sidecar.source") == source && r.key().contentEquals(keyBytes(id)))
                check(r.datum().contentEquals(codec.encode(value(id))))
                check(id > lastKey[key(id)]) { "Per-key publication order changed" }
                lastKey[key(id)] = id
                if (ordered || keyed) {
                    val lane = if (keyed) key(id) else r.partition()
                    val rank = if (id < trial.base) 0 else trial.completion[id - trial.base]
                    check(rank > lastCompletion[lane]) { "Order $ordering violated" }
                    lastCompletion[lane] = rank
                }
            }
        }
        check(seen.all { it }) { "Missing Kafka records" }
        println("AUDIT_OK topic=$topic records=$size offsets=${ends.entries.sortedBy { it.key.partition() }.joinToString(",") { it.value.toString() }}")
    }
    override fun close() = reader.close()
}

private class Trial(val base: Int, val size: Int) {
    val due = AtomicLongArray(size)
    val late = LongArray(size)
    val receipt = LongArray(size)
    val handled = LongArray(size)
    val work = LongArray(size)
    val completion = IntArray(size)
    var start = 0L
    var confirmed = 0L
    var first = 0L
    var last = 0L
    var drained = 0L
    var commits = 0
    var commitTime = 0L

    suspend fun admit(i: Int): Int {
        if (start == 0L) start = now()
        val planned = if (rate == 0L) now() else start + (if (even) i else i / batch * batch) * 1_000_000_000L / rate
        // The SDK can request the next event before the previous receipt
        // arrives. Never park the single-threaded receipt event loop.
        if (planned > now()) runInterruptible(Dispatchers.IO) {
            while (!Thread.currentThread().isInterrupted) {
                val left = planned - now()
                if (left <= 0) break
                LockSupport.parkNanos(left)
            }
        }
        due.set(i, planned)
        late[i] = now() - planned
        return base + i
    }
    fun confirm(i: Int) {
        confirmed = now()
        receipt[i] = confirmed - due.get(i)
    }
}

private class Worker(val arm: String) : AutoCloseable {
    val topic = "perf-$arm"
    val group = "group-$arm"
    private val sdk = if (arm == "sdk") Messaging("transfers-v1") else null
    private val producer = if (sdk != null) null else KafkaProducer(mapOf(
        "bootstrap.servers" to broker, "acks" to "all", "enable.idempotence" to "true",
        "linger.ms" to "3", "compression.type" to "snappy"
    ) + if (streams == 0) emptyMap() else mapOf("batch.size" to "131072"), // for its best speed
        ByteArraySerializer(), ByteArraySerializer())

    private fun record(id: Int): ProducerRecord<ByteArray, ByteArray> {
        val datum = codec.encode(value(id))
        val bytes = ByteBuffer.allocate(5 + datum.size).put(0.toByte()).putInt(42).put(datum).array()
        val record = ProducerRecord(topic, keyBytes(id), bytes)
        record.headers().add("sidecar.event-id", id.toString().encodeToByteArray())
            .add("sidecar.source", source.encodeToByteArray())
        return record
    }

    private suspend fun publishOne(id: Int) {
        if (sdk != null) {
            val r = sdk.publish("transfers", codec, Outgoing(id.toString(), value(id), keyBytes(id)))
            check(r.outcome == Outcome.PUBLISHED) { "Receipt ${r.outcome} ${r.reason}" }
            return
        }
        val done = CompletableDeferred<Unit>()
        producer!!.send(record(id)) { _, e -> if (e == null) done.complete(Unit) else done.completeExceptionally(e) }
        withTimeout(30_000) { done.await() }
    }

    suspend fun publish(t: Trial) {
        if (callers > 0 && t.size > 1) {
            // Every key belongs to one caller, so its order is defined.
            @OptIn(ExperimentalCoroutinesApi::class)
            withContext(Dispatchers.Default.limitedParallelism(1)) {
                repeat(callers) { caller ->
                    launch {
                        for (i in 0 until t.size) {
                            if ((t.base + i) % 256 % callers != caller) continue
                            publishOne(t.admit(i))
                            t.confirm(i)
                        }
                    }
                }
            }
            return
        }
        if (sdk != null && streams > 0 && t.size > 1) {
            // Every key belongs to one stream, so its order is defined.
            t.start = now()
            withContext(Dispatchers.Default) {
                repeat(streams) { stream ->
                    launch {
                        val mine = (0 until t.size).filter { (t.base + it) % 256 % streams == stream }
                        var n = 0
                        sdk.publishAll("transfers", codec, flow {
                            for (i in mine) {
                                val id = t.admit(i)
                                emit(Outgoing(id.toString(), value(id), keyBytes(id)))
                            }
                        }, batchSize = batch, lingerMillis = linger).collect { r ->
                            val i = mine[n++]
                            check(r.id == (t.base + i).toString() && r.outcome == Outcome.PUBLISHED) { "Receipt ${r.outcome} ${r.reason}" }
                            t.confirm(i)
                        }
                        check(n == mine.size)
                    }
                }
            }
            t.confirmed = now()
        } else if (sdk != null) {
            val input = flow {
                repeat(t.size) { i ->
                    val id = t.admit(i)
                    emit(Outgoing(id.toString(), value(id), keyBytes(id)))
                }
            }
            var i = 0
            sdk.publishAll("transfers", codec, input, batchSize = batch, lingerMillis = linger).collect { r ->
                check(r.id == (t.base + i).toString() && r.outcome == Outcome.PUBLISHED) { "Receipt ${r.outcome}" }
                t.confirm(i++)
            }
            check(i == t.size)
        } else if (even || streams > 0) {
            // The next event is due before this one is confirmed, so nothing may wait here.
            val done = CompletableDeferred<Unit>()
            val left = AtomicInteger(t.size)
            repeat(t.size) { i ->
                producer!!.send(record(t.admit(i))) { _, e ->
                    if (e != null) done.completeExceptionally(e)
                    else {
                        t.confirm(i)
                        if (left.decrementAndGet() == 0) done.complete(Unit)
                    }
                }
            }
            withTimeout(30_000) { done.await() }
        } else {
            for (first in 0 until t.size step batch) {
                val futures = (first until minOf(first + batch, t.size)).map { i ->
                    producer!!.send(record(t.admit(i)))
                }
                futures.forEach { it.get(30, TimeUnit.SECONDS) }
                futures.indices.forEach { t.confirm(first + it) }
            }
        }
    }

    suspend fun consume(t: Trial, ready: CompletableDeferred<Unit>?) {
        val stop = CompletableDeferred<Unit>()
        val seen = BooleanArray(t.size)
        var completed = 0
        // All handlers run on the caller's single coroutine event loop.
        suspend fun handle(id: Int, origin: String, bytes: ByteArray?, transfer: Transfer?) {
            val before = now()
            check(origin == source && bytes.contentEquals(keyBytes(id)) && transfer == value(id))
            if (ready != null && id == t.base - 1) {
                check(ready.complete(Unit))
                return
            }
            val i = id - t.base
            check(i in seen.indices && !seen[i]) { "Unexpected or repeated handler call" }
            seen[i] = true
            if (t.first == 0L) t.first = before
            if (delayed(i)) delay(slowMillis)
            t.completion[i] = ++completed
            t.last = now()
            t.work[i] = t.last - before
            t.handled[i] = t.last - t.due.get(i)
            if (completed == t.size) stop.complete(Unit)
        }
        if (sdk != null) {
            val work: suspend (Incoming<Transfer>) -> Unit = { e -> handle(e.id.toInt(), e.source, e.key, e.value) }
            when (ordering) {
                "partition" -> sdk.subscribe("ledger", codec, EventOrder.PARTITION, concurrency, stop, work)
                "key" -> sdk.subscribe("ledger", codec, EventOrder.KEY, concurrency, stop, work)
                else -> sdk.subscribe("ledger", codec, concurrency, stop, work)
            }
            t.drained = now()
        } else {
            consumer(group).use { c ->
                c.subscribe(listOf(topic))
                val deadline = now() + 150_000_000_000L
                while (!stop.isCompleted) {
                    check(now() < deadline) { "Native consume timed out" }
                    currentCoroutineContext().ensureActive()
                    val records = c.poll(Duration.ofMillis(100))
                    if (records.isEmpty) continue
                    suspend fun process(r: Record) {
                        handle(r.header("sidecar.event-id").toInt(), r.header("sidecar.source"),
                            r.key(), codec.decode("transfer/2", r.datum()))
                    }
                    val lanes = when (ordering) {
                        "partition" -> records.groupBy { it.partition() }.values.toList()
                        "key" -> records.groupBy { ByteBuffer.wrap(it.key()) }.values.toList()
                        else -> records.chunked(1)
                    }
                    // Start the next lane as soon as a handler is free.
                    val free = Semaphore(concurrency)
                    coroutineScope {
                        for (lane in lanes) {
                            free.acquire()
                            launch { try { lane.forEach { process(it) } } finally { free.release() } }
                        }
                    }
                    val before = now()
                    c.commitSync()
                    t.commitTime += now() - before
                    t.commits++
                }
                t.drained = now()
            }
        }
        check(completed == t.size && seen.all { it })
    }
    override fun close() {
        producer?.close()
        sdk?.close()
    }
}

private val engine = System.getenv("ENGINE_PID")?.toLong()?.let { ProcessHandle.of(it).orElseThrow() }
private fun cpu(p: ProcessHandle?) = p?.info()?.totalCpuDuration()?.orElseThrow()?.toMillis() ?: 0L
private fun peak(p: ProcessHandle?): Long {
    if (p == null) return 0L
    val field = File("/proc/${p.pid()}/status").readLines().single { it.startsWith("VmHWM:") }
    return field.substringAfter(':').trim().substringBefore(' ').toLong()
}

// Snapshot outside timed intervals. Duplex includes delivery and commit
// of the readiness marker, but its publication precedes the snapshot.
private class Sample {
    private val metrics = if (engine == null) emptyList() else {
        val url = URI("http://127.0.0.1:9464/metrics").toURL().openConnection()
        url.connectTimeout = 3000
        url.readTimeout = 3000
        url.getInputStream().bufferedReader().use { it.readLines() }
    }
    fun metric(operation: String, suffix: String): Double =
        metrics.singleOrNull { it.startsWith("sidecar_operation_seconds_${suffix}{") &&
            it.contains("operation=\"$operation\"") }?.substringAfter("} ")?.toDouble() ?: 0.0
    fun counter(result: String): Long =
        metrics.singleOrNull { it.startsWith("sidecar_events_total{") &&
            it.contains("operation=\"pollbench\"") && it.contains("result=\"$result\"") &&
            it.contains("binding=\"ledger\"") }?.substringAfter("} ")?.toDouble()?.toLong() ?: 0L
    val jvm = cpu(ProcessHandle.current())
    val go = cpu(engine)
}

private fun percentiles(name: String, times: LongArray): String {
    times.sort()
    return listOf(50, 95, 99).joinToString(" ") { p ->
        val index = (times.size * p + 99) / 100 - 1
        "${name}_p${p}_us=${times[index] / 1000}"
    }
}

private fun report(arm: String, run: Int, mode: String, t: Trial, before: Sample) {
    val after = Sample()
    fun delta(op: String, suffix: String) = after.metric(op, suffix) - before.metric(op, suffix)
    val from = if (mode == "consume") t.first else t.start
    val until = when (mode) {
        "publish" -> t.confirmed
        "consume" -> t.drained
        else -> maxOf(t.confirmed, t.drained)
    }
    check(until > from && from != 0L)
    val fields = mutableListOf("PERF arm=$arm run=$run mode=$mode records=$count concurrency=$concurrency",
        "rps=${count * 1_000_000_000L / (until - from)} elapsed_us=${(until - from) / 1000}",
        "jvm_cpu_ms=${after.jvm - before.jvm} go_cpu_ms=${after.go - before.go}",
        "jvm_peak_kib=${peak(ProcessHandle.current())} go_peak_kib=${peak(engine)}")
    if (mode != "consume") {
        val batches = if (arm == "native") (if (callers > 0 || streams > 0) count else count / batch) else delta("publish", "count").toInt()
        check(batches > 0)
        fields += "batches=$batches"
        // Pair timestamps by record before percentiles sorts each array in place.
        if (mode == "duplex") {
            val samples = LongArray(t.size)
            var n = 0
            for (i in t.handled.indices) {
                if (delayed(i)) continue
                val elapsed = t.handled[i] - t.late[i]
                check(elapsed >= 0)
                samples[n++] = elapsed
            }
            fields += "undelayed_records=$n"
            if (n > 0) fields += percentiles("undelayed", samples.copyOf(n))
        }
        fields += percentiles("schedule", t.late)
        fields += percentiles("receipt", t.receipt)
    }
    if (mode != "publish") {
        if (arm == "sdk") {
            val frames = delta("deliver", "count").toInt()
            val delivered = if (mode == "duplex") count + 1 else count
            // The SDK keeps more events waiting than it handles at once. The
            // sidecar sends at most 64 in one frame.
            val largestFrame = 64
            check(frames in ((delivered + largestFrame - 1) / largestFrame)..delivered) {
                "Unexpected delivery frame count: $frames"
            }
            val sendMicros = (delta("deliver", "sum") * 1e6).toLong()
            fields += "delivery_frames=$frames delivery_records=$delivered send_total_us=$sendMicros"
            fun change(key: String) = after.counter(key) - before.counter(key)
            val polls = change("polls")
            val single = change("single_polls")
            val distinct = change("partition_sum")
            val largest = change("largest_sum")
            val requests = change("fetch_requests")
            check(change("polled_records") == delivered.toLong() && requests > 0L)
            check(polls > 0L && single in 0L..polls && distinct in polls..(polls * partitions))
            check(largest in polls..delivered.toLong() && (!ordered || frames >= largest))
            fields += "partition_fetch_kib=$partitionFetchKiB fetch_requests=$requests polls=$polls"
            fields += "single_polls=$single partition_sum=$distinct largest_sum=$largest"
        }
        val commits = if (arm == "native") t.commits else delta("commit", "count").toInt()
        val total = if (arm == "native") t.commitTime else (delta("commit", "sum") * 1e9).toLong()
        check(commits > 0)
        fields += "commits=$commits commit_mean_us=${total / commits / 1000} tail_us=${(t.drained - t.last) / 1000}"
        fields += percentiles("handler", t.work)
        if (mode == "duplex") fields += percentiles("end_to_end", t.handled)
    }
    println(fields.joinToString(" "))
}

private suspend fun round(worker: Worker, audit: Audit, run: Int) = coroutineScope {
    val base = run * (2 * count + 1)
    val backlog = Trial(base, count)
    val publishStart = Sample()
    worker.publish(backlog)
    report(worker.arm, run, "publish", backlog, publishStart)
    val consumeStart = Sample()
    worker.consume(backlog, null)
    report(worker.arm, run, "consume", backlog, consumeStart)
    audit.verify(backlog)

    // The first identifiable record proves the consumer has an assignment.
    // No trial data is sent until this marker reaches its handler.
    worker.publish(Trial(base + count, 1))
    val live = Trial(base + count + 1, count)
    val ready = CompletableDeferred<Unit>()
    val start = Sample()
    val publisher = launch(Dispatchers.IO) {
        ready.await()
        worker.publish(live)
    }
    worker.consume(live, ready)
    publisher.join()
    report(worker.arm, run, "duplex", live, start)
    audit.verify(live, marker = true)
}

fun main(args: Array<String>) = runBlocking {
    val arm = args.single()
    require(arm in setOf("sdk", "native") && (arm == "sdk") == (engine != null))
    require(count in 64..262144 && count % batch == 0 && runs in 3..10)
    require(concurrency in setOf(8, 16, 32, 64))
    require(callers == 0 || callers in 1..256 && 256 % callers == 0 && rate == 0L && !hot)
    require(streams == 0 || streams in 1..32 && 256 % streams == 0 && rate == 0L && callers == 0 && !hot)
    require(eventBytes in 0..900_000)
    println("PROFILE arm=$arm count=$count runs=$runs rate=$rate partitions=$partitions hot=$hot ordering=$ordering slow_every=$slowEvery slow_ms=$slowMillis concurrency=$concurrency callers=$callers streams=$streams event_bytes=$eventBytes sdk_partition_fetch_kib=$partitionFetchKiB")
    Worker(arm).use { worker ->
        Audit(worker.topic, worker.group).use { audit ->
            for (run in 0..runs) withTimeout(240_000) { round(worker, audit, run) }
        }
    }
    println("WORKER_OK arm=$arm audited=${(runs + 1) * (2 * count + 1)}")
}
