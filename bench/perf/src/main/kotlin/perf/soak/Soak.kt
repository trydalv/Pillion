package perf.soak

import kotlinx.coroutines.*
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
import java.nio.ByteBuffer
import java.time.Duration
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicIntegerArray
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.LockSupport
import kotlin.coroutines.EmptyCoroutineContext
import kotlin.random.Random
import kotlin.system.exitProcess

// Two pods read one topic with order per key. Each handler publishes a result with the
// same number, and only then its event is done. An independent client reads the results:
// for every key the numbers have to appear in order and without a gap. A number that
// appears again is a repeat, which is allowed.
private const val brokers = "broker1:29092,broker2:29092,broker3:29092"
private const val input = "soak-in"
private const val results = "soak-out"
private const val keys = 512

/** One event in this many fails until its application has been started again. */
private const val poison = 100_003L

private data class Transfer(val number: Long, val amount: Long, val currency: String)

private val codec = AvroCodec.fromSchemaJson<Transfer>("transfer/2",
    (1..2).associate { "transfer/$it" to File("fixtures/transfer-v$it.avsc").readText().trimEnd('\r', '\n') },
    { v, schema ->
        GenericData.Record(schema).apply {
            put("number", v.number)
            put("amount", v.amount)
            put("currency", v.currency)
        }
    }, { Transfer(it["number"] as Long, it["amount"] as Long, it["currency"].toString()) })

private fun key(number: Long) = ByteBuffer.allocate(4).putInt((number % keys).toInt()).array()

/** The time travels with the event, so that the reader can tell how long it took. */
private fun value(number: Long, sent: Long) = Transfer(number, sent, "NOK")

private fun state(name: String) = File("/results/$name")

// The handlers of one application share a thread and suspend. Those of the other run on
// several threads and block them.
private fun application(name: String, threads: Int) = runBlocking(
    if (threads == 1) EmptyCoroutineContext else Dispatchers.IO.limitedParallelism(threads)) {
    val stop = CompletableDeferred<Unit>()
    Runtime.getRuntime().addShutdownHook(Thread {
        stop.complete(Unit)
        Thread.sleep(8_000) // the main thread ends the process when it has drained
    })
    println("APP_START name=$name threads=$threads")
    val running = AtomicIntegerArray(keys)
    val most = AtomicInteger()
    val busy = AtomicInteger()
    try {
        Messaging("transfers-v1").use { messaging ->
            messaging.subscribe("work", codec, EventOrder.KEY, 16, stop) { event ->
                val transfer = checkNotNull(event.value)
                check(event.id == "${transfer.number}" && event.key.contentEquals(key(transfer.number)))
                val slot = (transfer.number % keys).toInt()
                if (running.incrementAndGet(slot) != 1) {
                    println("APP_OVERLAP name=$name event=${event.id}")
                    state("overlap").writeText("$name ${event.id}")
                }
                val now = busy.incrementAndGet()
                if (now > most.get()) most.set(now)
                try {
                    val work = Random.nextLong(8)
                    if (threads == 1) delay(work) else Thread.sleep(work)
                    // One in a hundred fails once.
                    if (event.attempt == 1 && Random.nextInt(100) == 0) throw RetryEvent()
                    if (transfer.number % poison == poison - 1) {
                        val failures = state("poison-${transfer.number}")
                        val before = if (failures.exists()) failures.readText().toInt() else 0
                        if (before < 3) {
                            failures.writeText("${before + 1}")
                            error("poison")
                        }
                    }
                    val receipt = messaging.publish("results", codec, Outgoing(event.id, transfer, event.key))
                    if (receipt.outcome != Outcome.PUBLISHED) throw RetryEvent("${receipt.outcome} ${receipt.reason}")
                } finally {
                    busy.decrementAndGet()
                    running.decrementAndGet(slot)
                }
            }
        }
    } catch (e: HandlerFailed) {
        println("APP_FAILED name=$name event=${e.eventId} cause=${e.cause}")
        Runtime.getRuntime().halt(1)
    }
    println("APP_DRAINED name=$name at_once=${most.get()}")
    System.out.flush()
    Runtime.getRuntime().halt(0)
}

private class Producer : AutoCloseable {
    private val failure = AtomicReference<Exception>()
    private val producer = KafkaProducer(mapOf(
        "bootstrap.servers" to brokers, "acks" to "all", "enable.idempotence" to "true", "linger.ms" to "5",
        "delivery.timeout.ms" to "300000", "request.timeout.ms" to "10000"
    ), ByteArraySerializer(), ByteArraySerializer())

    fun send(number: Long) {
        failure.get()?.let { throw it }
        val datum = codec.encode(value(number, System.currentTimeMillis()))
        val framed = ByteBuffer.allocate(5 + datum.size).put(0.toByte()).putInt(42).put(datum).array()
        val record = ProducerRecord(input, key(number), framed)
        record.headers().add("sidecar.event-id", "$number".encodeToByteArray())
            .add("sidecar.source", "urn:local:soak".encodeToByteArray())
        producer.send(record) { _, e -> if (e != null) failure.compareAndSet(null, e) }
    }

    override fun close() {
        producer.flush()
        failure.get()?.let { throw it }
        producer.close()
    }
}

private class Audit {
    val next = LongArray(keys) { it.toLong() }
    var done = 0L
    var repeats = 0L
    val delays = ArrayList<Long>()

    fun add(record: ConsumerRecord<ByteArray, ByteArray>) {
        val number = record.headers().lastHeader("sidecar.event-id").value().decodeToString().toLong()
        val transfer = codec.decode("transfer/2", record.value().copyOfRange(5, record.value().size))
        check(transfer.number == number && record.key().contentEquals(key(number))) { "Changed event $number" }
        val slot = (number % keys).toInt()
        if (number < next[slot]) {
            repeats++
            return
        }
        check(number == next[slot]) { "Key $slot expected ${next[slot]}, got $number at ${record.partition()}/${record.offset()}" }
        next[slot] += keys
        done++
        delays += System.currentTimeMillis() - transfer.amount
    }
}

private fun control(rate: Long, minutes: Long) {
    val total = rate * 60 * minutes / keys * keys
    var sent = 0L
    val audit = Audit()
    val consumer = KafkaConsumer(mapOf("bootstrap.servers" to brokers, "enable.auto.commit" to "false",
        "isolation.level" to "read_committed"), ByteArrayDeserializer(), ByteArrayDeserializer())
    val parts = consumer.partitionsFor(results).map { TopicPartition(results, it.partition()) }
    consumer.assign(parts)
    consumer.seekToBeginning(parts)
    val producer = Producer()
    val began = System.nanoTime()
    val sender = Thread {
        while (sent < total) {
            val left = began + sent * 1_000_000_000L / rate - System.nanoTime()
            if (left > 0) LockSupport.parkNanos(left) else producer.send(sent++)
        }
        producer.close()
    }
    var broken: Throwable? = null
    sender.setUncaughtExceptionHandler { _, e -> broken = e }
    sender.start()
    var report = System.nanoTime()
    var progress = report
    while (audit.done < total) {
        broken?.let { throw it }
        val before = audit.done
        for (record in consumer.poll(Duration.ofMillis(200))) audit.add(record)
        val now = System.nanoTime()
        if (audit.done > before) progress = now
        check(!state("overlap").exists()) { "Two handlers ran for one key: ${state("overlap").readText()}" }
        check(now - progress < 300_000_000_000L) { "Nothing has finished for five minutes. The oldest open event is ${audit.next.min()}" }
        // The script waits for this number to become small after every fault.
        val written = state("open.new")
        written.writeText("${sent - audit.done}")
        written.renameTo(state("open"))
        if (now - report >= 60_000_000_000L) {
            report = now
            audit.delays.sort()
            fun at(share: Double) = audit.delays.getOrElse((audit.delays.size * share).toInt()) { -1 }
            println("MINUTE sent=$sent done=${audit.done} open=${sent - audit.done} repeats=${audit.repeats} " +
                "p50_ms=${at(.5)} p99_ms=${at(.99)} max_ms=${audit.delays.lastOrNull() ?: -1}")
            audit.delays.clear()
        }
    }
    // Every event has a result. The groups have to agree, once the last commits are through.
    val group = KafkaConsumer(mapOf("bootstrap.servers" to brokers, "group.id" to "soak-work", "enable.auto.commit" to "false"),
        ByteArrayDeserializer(), ByteArrayDeserializer())
    val inputs = group.partitionsFor(input).map { TopicPartition(input, it.partition()) }.toSet()
    val ends = group.endOffsets(inputs)
    val deadline = System.nanoTime() + 60_000_000_000L
    while (inputs.any { (group.committed(inputs)[it]?.offset() ?: 0L) != ends.getValue(it) }) {
        check(System.nanoTime() < deadline) { "Some events are not committed" }
        Thread.sleep(500)
    }
    check(ends.values.sum() == total) { "Expected $total events, found ${ends.values.sum()}" }
    println("SOAK_OK events=$total repeats=${audit.repeats} minutes=$minutes rate=$rate")
}

fun main(args: Array<String>) {
    try {
        if (args[0] == "control") control(args[1].toLong(), args[2].toLong()) else application(args[0], args[1].toInt())
    } catch (e: Throwable) {
        e.printStackTrace()
        System.err.flush()
        Runtime.getRuntime().halt(1)
    }
    exitProcess(0)
}
