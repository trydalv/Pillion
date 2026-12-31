package perf.load

import kotlinx.coroutines.*
import org.apache.avro.generic.GenericData
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.ByteArraySerializer
import pillion.*
import java.io.File
import java.net.InetSocketAddress
import java.net.Socket
import java.nio.ByteBuffer
import java.util.BitSet
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.LockSupport
import kotlin.random.Random
import kotlin.system.exitProcess

// One packaged SDK consumer against a separately limited release sidecar.
// A native producer stands in for other services writing to the same topic.
internal const val brokers = "broker1:29092,broker2:29092,broker3:29092"
internal const val source = "urn:local:transfers"
internal const val keys = 256
internal const val late = 1_000_000_000L
internal val topic = System.getenv("TOPIC")
private val group = System.getenv("GROUP")
internal val bytes = System.getenv("RECORD_BYTES").toInt()
internal val backlog = System.getenv("BACKLOG").toInt()
internal val rate = System.getenv("RATE").toLong()
internal val seconds = System.getenv("SECONDS").toInt()
private val unique = System.getenv("UNIQUE_PERCENT").toInt()
internal val fault = System.getenv("FAULT") == "1"
private val ordering = System.getenv("ORDERING")
internal val ordered = ordering != "none"
internal suspend fun consume(messaging: Messaging, stop: Deferred<Unit>, handler: suspend (Incoming<Transfer>) -> Unit) =
    if (ordered) messaging.subscribe("ledger", codec, EventOrder.valueOf(ordering.uppercase()), 64, stop, handler)
    else messaging.subscribe("ledger", codec, concurrency = 64, drain = stop, handler = handler)
private val live = (rate * seconds).toInt()
internal val total = backlog + live
internal fun now() = System.nanoTime()

internal data class Transfer(val number: Long, val amount: Long, val currency: String)

// Mix fresh random text with a repeated phrase, so a record compresses by
// roughly 133 / UNIQUE_PERCENT whatever the producer batch holds.
private val pool: List<String> = run {
    val random = Random(7)
    val alphabet = (('a'..'z') + ('A'..'Z') + ('0'..'9') + '-' + '_').toCharArray()
    fun text(n: Int) = String(CharArray(n) { alphabet[random.nextInt(alphabet.size)] })
    val phrase = text(64)
    List(maxOf(61, 24_000_000 / bytes)) {
        buildString(bytes) {
            while (length < bytes) {
                append(text(16 * unique))
                repeat((1600 - 16 * unique) / 64) { append(phrase) }
            }
            setLength(bytes)
        }
    }
}
internal fun value(id: Int) = Transfer(id.toLong(), 1000L + id, pool[id % pool.size])
internal fun keyBytes(id: Int) = ByteBuffer.allocate(4).putInt(id % keys).array()
internal val codec = AvroCodec.fromSchemaJson<Transfer>("transfer/2",
    (1..2).associate { "transfer/$it" to File("fixtures/transfer-v$it.avsc").readText().trimEnd('\r', '\n') },
    { v, schema ->
        GenericData.Record(schema).apply {
            put("number", v.number)
            put("amount", v.amount)
            put("currency", v.currency)
        }
    }, { Transfer(it["number"] as Long, it["amount"] as Long, it["currency"].toString()) })

private class Sender : AutoCloseable {
    private val producer = KafkaProducer(mapOf(
        "bootstrap.servers" to brokers, "acks" to "all", "enable.idempotence" to "true",
        "linger.ms" to "10", "batch.size" to "131072", "compression.type" to "zstd",
        "buffer.memory" to "67108864", "delivery.timeout.ms" to "60000", "request.timeout.ms" to "10000"
    ), ByteArraySerializer(), ByteArraySerializer())
    private val failure = AtomicReference<Exception>()
    fun send(id: Int) {
        failure.get()?.let { throw it }
        val datum = codec.encode(value(id))
        val framed = ByteBuffer.allocate(5 + datum.size).put(0.toByte()).putInt(42).put(datum).array()
        val record = ProducerRecord(topic, keyBytes(id), framed)
        record.headers().add("sidecar.event-id", id.toString().encodeToByteArray())
            .add("sidecar.source", source.encodeToByteArray())
        producer.send(record) { _, e -> if (e != null) failure.compareAndSet(null, e) }
    }
    fun flush() {
        producer.flush()
        failure.get()?.let { throw it }
    }
    fun ratio(): Double = 1 / (producer.metrics().entries
        .single { it.key.name() == "compression-rate-avg" && it.key.group() == "producer-metrics" }
        .value.metricValue() as Double)
    override fun close() = producer.close()
}

internal fun percentile(sorted: List<Long>, p: Int) =
    if (sorted.isEmpty()) -1 else sorted[(sorted.size * p + 99) / 100 - 1] / 1_000_000

// Separate a long pause from later, shorter ones after a fault.
private class Delays {
    private class Window(val from: Long, var to: Long, var worst: Long, var records: Int, val keys: MutableSet<Int>)
    private val windows = ArrayList<Window>()
    fun add(at: Long, latency: Long, key: Int) {
        val open = windows.lastOrNull()?.takeIf { at - it.to < 2000 }
            ?: Window(at, at, 0, 0, HashSet()).also { windows += it }
        open.to = at
        open.worst = maxOf(open.worst, latency)
        open.records++
        open.keys += key
    }
    fun print() = windows.forEach {
        println("LATE from_ms=${it.from} to_ms=${it.to} worst_ms=${it.worst} records=${it.records} keys=${it.keys.size}")
    }
}

// The sidecar must finish with a commit for every record, including after replay.
private fun auditOffsets() = KafkaConsumer(mapOf("bootstrap.servers" to brokers, "group.id" to group,
    "enable.auto.commit" to "false"), ByteArrayDeserializer(), ByteArrayDeserializer()).use { c ->
    val parts = c.partitionsFor(topic).map { TopicPartition(topic, it.partition()) }.toSet()
    val ends = c.endOffsets(parts)
    val offsets = c.committed(parts)
    for (p in parts) check((offsets[p]?.offset() ?: 0L) == ends.getValue(p)) { "Uncommitted records in $p" }
    check(ends.values.sum() == total.toLong()) { "Expected $total records, found ${ends.values.sum()}" }
}

private suspend fun trial() = coroutineScope {
    check(backlog % keys == 0 && rate in 1..5000 && seconds in 10..120 && bytes in 16..900_000 && unique in 1..100)
    val started = AtomicLong()
    fun due(id: Int) = started.get() + (id - backlog) * 1_000_000_000L / rate
    val sender = Sender()
    val filling = now()
    repeat(backlog) { sender.send(it) }
    sender.flush()
    val ratio = sender.ratio()
    println("BACKLOG records=$backlog raw_mib=${backlog.toLong() * bytes shr 20} ratio=${"%.1f".format(ratio)} fill_ms=${(now() - filling) / 1_000_000}")

    val stop = CompletableDeferred<Unit>()
    val seen = BitSet(total)
    val next = IntArray(keys) { it } // the first unfinished event of each key
    var completed = 0
    var duplicates = 0
    var backlogDone = 0
    var caught = 0L
    var last = 0L
    var stall = 0L
    var kill = 0L
    var recovered = 0L
    val steady = ArrayList<Long>(live)
    var worst = 0L
    val delays = Delays()
    val messaging = Messaging("transfers-v1")
    var reconnects = 0
    val states = launch {
        messaging.subscriptionStates.collect { if (it["ledger"] == SubscriptionState.RECONNECTING) reconnects++ }
    }
    // The SDK retries a missing sidecar forever. A killed one ends the case.
    val watch = launch(Dispatchers.IO) {
        var failures = 0
        while (isActive) {
            delay(500)
            failures = try {
                Socket().use { it.connect(InetSocketAddress("127.0.0.1", 7000), 1000) }
                0
            } catch (_: java.io.IOException) { failures + 1 }
            if (failures >= 6) {
                println("SIDECAR_LOST completed=$completed total=$total")
                System.out.flush()
                Runtime.getRuntime().halt(3)
            }
        }
    }
    started.set(now())
    val publisher = launch(Dispatchers.IO) {
        for (id in backlog until total) {
            while (true) {
                val left = due(id) - now()
                if (left <= 0) break
                LockSupport.parkNanos(left)
            }
            sender.send(id)
        }
        sender.flush()
    }
    // Handlers share this coroutine's single thread.
    consume(messaging, stop) { e ->
        val id = e.id.toInt()
        val at = now()
        check(id in 0 until total && e.source == source && e.key.contentEquals(keyBytes(id)) && e.value == value(id))
        val key = id % keys
        if (seen[id]) {
            duplicates++
            return@consume
        }
        // A gap means either loss or a later event completing first.
        check(!ordered || id == next[key]) { "Key $key expected ${next[key]}, got $id" }
        seen.set(id)
        while (next[key] < total && seen[next[key]]) next[key] += keys
        completed++
        if (last != 0L && caught != 0L) stall = maxOf(stall, at - last)
        last = at
        if (id < backlog) backlogDone++ else {
            val latency = at - due(id)
            // Caught up means that no key still waits for an event due over a second ago.
            if (caught == 0L && backlogDone == backlog && latency < late &&
                next.all { it >= total || at - due(it) < late }) {
                caught = at
                println("CAUGHT_UP ms=${(caught - started.get()) / 1_000_000}")
            }
            if (caught != 0L) {
                steady += latency
                worst = maxOf(worst, latency)
                if (kill != 0L && latency >= late) {
                    recovered = at
                    delays.add((at - kill) / 1_000_000, latency / 1_000_000, key)
                }
            }
            if (fault && kill == 0L && caught != 0L && at - caught > 3_000_000_000L) {
                kill = at
                println("FAULT at=${java.time.Instant.now()}")
                File("/results/$topic.steady").writeText("ready")
            }
        }
        if (completed == total) stop.complete(Unit)
    }
    publisher.join()
    watch.cancel()
    states.cancel()
    check(completed == total && next.all { it >= total })
    sender.close()
    messaging.close()
    auditOffsets()
    delays.print()
    steady.sort()
    println("LOAD topic=$topic record_bytes=$bytes ratio=${"%.1f".format(ratio)} records=$total " +
        "caught_ms=${if (caught == 0L) -1 else (caught - started.get()) / 1_000_000} " +
        "live_p50_ms=${percentile(steady, 50)} live_p99_ms=${percentile(steady, 99)} live_max_ms=${worst / 1_000_000} " +
        "stall_ms=${stall / 1_000_000} recovered_ms=${if (recovered == 0L) 0 else (recovered - kill) / 1_000_000} " +
        "reconnects=$reconnects duplicates=$duplicates missing=0")
}

fun main() {
    try {
        runBlocking { withTimeout(210_000) { if (System.getenv("PUBLISH") == "1") publishTrial() else trial() } }
    } catch (e: Throwable) {
        e.printStackTrace()
        exitProcess(1)
    }
    exitProcess(0)
}
