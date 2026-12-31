package perf.load

import kotlinx.coroutines.*
import kotlinx.coroutines.flow.flow
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import pillion.*
import java.io.File
import java.time.Duration
import java.util.BitSet
import java.util.concurrent.atomic.AtomicInteger

// The sidecar accepts four publishing streams. Each key stays on one stream.
private const val streams = 4
private const val published = 1.toByte()
private const val unknown = 2.toByte()

private class Stored(val ids: BitSet, val duplicates: Int, val reordered: Int)

// Read the topic with an independent client and check every stored event.
private fun audit(): Stored = KafkaConsumer(mapOf("bootstrap.servers" to brokers, "enable.auto.commit" to "false",
    "isolation.level" to "read_committed"), ByteArrayDeserializer(), ByteArrayDeserializer()).use { c ->
    val parts = c.partitionsFor(topic).map { TopicPartition(topic, it.partition()) }
    c.assign(parts)
    c.seekToBeginning(parts)
    val ends = c.endOffsets(parts)
    val ids = BitSet(total)
    val highest = IntArray(keys) { -1 }
    var duplicates = 0
    var reordered = 0
    while (parts.any { c.position(it) < ends.getValue(it) }) for (r in c.poll(Duration.ofSeconds(1))) {
        val id = r.headers().lastHeader("sidecar.event-id").value().decodeToString().toInt()
        check(id in 0 until total && r.headers().lastHeader("sidecar.source").value().decodeToString() == source &&
            r.key().contentEquals(keyBytes(id)) &&
            codec.decode("transfer/2", r.value().copyOfRange(5, r.value().size)) == value(id)) { "Changed event $id" }
        if (ids[id]) duplicates++ else {
            ids.set(id)
            if (id < highest[id % keys]) reordered++
            highest[id % keys] = maxOf(highest[id % keys], id)
        }
    }
    Stored(ids, duplicates, reordered)
}

internal suspend fun publishTrial() = coroutineScope {
    check(backlog % keys == 0 && rate in 1..5000 && seconds in 10..120 && bytes in 16..900_000)
    val outcomes = ByteArray(total)
    val times = LongArray(total)
    val interrupted = AtomicInteger()
    val messaging = Messaging("transfers-v1")
    val seen = BitSet(total)
    val stop = CompletableDeferred<Unit>()
    val consumer = if (System.getenv("CONSUME") != "1") null else launch {
        messaging.subscribe("ledger", codec, requirePartitionOrder = ordered, concurrency = 64, drain = stop) { e ->
            check(e.value == value(e.id.toInt()))
            seen.set(e.id.toInt())
        }
    }

    // An uncertain event is counted and never sent again. Events that the SDK
    // did not send go out on the next stream.
    suspend fun send(range: IntRange, due: ((Int) -> Long)?) = coroutineScope {
        for (stream in 0 until streams) launch(Dispatchers.Default) {
            val mine = range.filter { it % keys % streams == stream }
            while (true) {
                val left = mine.filter { outcomes[it] == 0.toByte() }
                if (left.isEmpty()) break
                try {
                    messaging.publishAll("transfers", codec, flow {
                        for (id in left) {
                            if (due != null) delay((due(id) - now()) / 1_000_000)
                            emit(Outgoing(id.toString(), value(id), keyBytes(id)))
                        }
                    }).collect { r ->
                        val id = r.id.toInt()
                        when (r.outcome) {
                            Outcome.PUBLISHED -> outcomes[id] = published
                            Outcome.UNKNOWN -> outcomes[id] = unknown
                            Outcome.REJECTED -> check(r.reason == "NOT_SENT") { "Rejected $id: ${r.reason}" }
                        }
                        times[id] = now()
                    }
                } catch (e: Exception) {
                    ensureActive()
                    if (e !is PublishInterrupted && !e.javaClass.name.startsWith("io.grpc.Status")) throw e
                    println("INTERRUPTED stream=$stream cause=${(e.cause ?: e).javaClass.simpleName}")
                    interrupted.incrementAndGet()
                    delay(200)
                }
            }
        }
    }

    // Warm up with one burst of every key, then measure the rest.
    send(0 until keys, null)
    val burst = now()
    send(keys until backlog, null)
    val burstMs = (now() - burst) / 1_000_000
    println("BURST records=${backlog - keys} ms=$burstMs")
    val started = now()
    fun due(id: Int) = started + (id - backlog) * 1_000_000_000L / rate
    var kill = 0L
    val marker = if (!fault) null else launch {
        delay(5000)
        kill = now()
        File("/results/$topic.steady").writeText("ready")
    }
    send(backlog until total, ::due)
    marker?.join()

    val stored = withContext(Dispatchers.IO) { audit() }
    val missing = (0 until total).count { outcomes[it] == published && !stored.ids[it] }
    val lost = (0 until total).filter { outcomes[it] == unknown }
    if (consumer != null) {
        while ((stored.ids.clone() as BitSet).apply { andNot(seen) }.cardinality() > 0) delay(50)
        stop.complete(Unit)
        consumer.join()
    }
    messaging.close()
    val live = (backlog until total).filter { outcomes[it] == published }
    val latencies = live.map { times[it] - due(it) }.sorted()
    val stall = live.map { times[it] }.sorted().zipWithNext { a, b -> b - a }.max()
    val recovered = live.filter { kill != 0L && times[it] > kill && times[it] - due(it) >= late }.maxOfOrNull { times[it] }
    check(missing == 0) { "$missing confirmed events are not in Kafka" }
    println("LOAD topic=$topic record_bytes=$bytes records=$total burst_ms=$burstMs " +
        "live_p50_ms=${percentile(latencies, 50)} live_p99_ms=${percentile(latencies, 99)} " +
        "live_max_ms=${latencies.last() / 1_000_000} stall_ms=${stall / 1_000_000} " +
        "recovered_ms=${if (recovered == null) 0 else (recovered - kill) / 1_000_000} " +
        "duplicates=${stored.duplicates} missing=0 unknown=${lost.size} unknown_stored=${lost.count { stored.ids[it] }} " +
        "interrupted=${interrupted.get()} reordered=${stored.reordered}")
}
