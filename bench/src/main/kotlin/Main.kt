package bench

import com.fasterxml.jackson.databind.ObjectMapper
import com.google.protobuf.ByteString
import io.grpc.ManagedChannelBuilder
import io.grpc.stub.StreamObserver
import org.apache.avro.Schema
import org.apache.avro.generic.GenericDatumReader
import org.apache.avro.generic.GenericRecord
import org.apache.avro.io.DecoderFactory
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.TopicExistsException
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.ByteArraySerializer
import java.io.File
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.ByteBuffer
import java.time.Duration
import java.util.concurrent.*

private const val topic = "sidecar-m1"
private const val broker = "kafka:29092"
private val size = System.getenv("SIZE").toInt()
private val count = System.getenv("COUNT").toInt()
private val batch = System.getenv("BATCH").toInt()
private val schemaText = File("event.avsc").readText()
internal val source = File("/tmp/events.bin").readBytes()

private fun verifyFixture() {
    require(source.size == count * size)
    val reader = GenericDatumReader<GenericRecord>(Schema.Parser().parse(schemaText))
    repeat(count) { i ->
        val decoder = DecoderFactory.get().binaryDecoder(source, i * size, size, null)
        val datum = reader.read(null, decoder)
        check(datum["id"] == i.toLong() && decoder.isEnd)
    }
}

internal fun schemaId(subjectTopic: String = topic): Int {
    val json = ObjectMapper()
    val body = json.writeValueAsString(mapOf("schema" to schemaText))
    val request = HttpRequest.newBuilder(URI.create("http://registry:8081/subjects/$subjectTopic-value/versions"))
        .timeout(Duration.ofSeconds(15))
        .header("Content-Type", "application/vnd.schemaregistry.v1+json")
        .POST(HttpRequest.BodyPublishers.ofString(body)).build()
    val result = HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString())
    check(result.statusCode() == 200) { result.body() }
    return json.readTree(result.body()).required("id").intValue().also { check(it > 0) }
}

private val warmups = System.getenv("WARMUPS")?.toInt() ?: 0
private val runs = System.getenv("RUNS")?.toInt() ?: 1

private fun rounds(run: (String) -> Unit) {
    require(warmups in 0..20 && runs in 1..100)
    repeat(warmups) { run("warmup-${it + 1}") }
    repeat(runs) { run("sample-${it + 1}") }
}

private fun report(round: String, mode: String, start: Long, latencies: LongArray, end: Long = System.nanoTime()) {
    val elapsed = end - start
    latencies.sort()
    fun us(p: Int) = latencies[(latencies.size - 1) * p / 100] / 1000
    println("round=$round mode=$mode records=$count datum_bytes=$size records_per_sec=${count * 1000000000L / elapsed} " +
        "p50_us=${us(50)} p95_us=${us(95)} p99_us=${us(99)}")
}

private const val window = 8192
private val rate = System.getenv("RATE")?.toInt() ?: 0

// Absolute deadlines retain queueing delay when the producer falls behind.
// Release both producers in the same microbursts to avoid per-record timer overhead.
internal fun pace(deadline: Long) {
    while (true) {
        val remaining = deadline - System.nanoTime()
        if (remaining <= 0L) return
        java.util.concurrent.locks.LockSupport.parkNanos(remaining)
    }
}

private val readBatch = System.getenv("READ_BATCH")?.toInt() ?: batch
private val diagnose = System.getenv("DIAGNOSE") == "1"

// One observation per frame. Keep cumulative lateness distinct from the
// time actually spent in the credit gate or gRPC submission call.
private class SenderTiming {
    private val frames = (count + batch - 1) / batch
    private val late = LongArray(frames)
    private val credit = LongArray(frames)
    private val submit = LongArray(frames)
    private val collectors = java.lang.management.ManagementFactory.getGarbageCollectorMXBeans()
    private fun gcMillis() = collectors.sumOf { it.collectionTime.coerceAtLeast(0L) }
    private val gcStart = gcMillis()

    fun admitted(index: Int, due: Long, ready: Long, acquired: Long) {
        late[index] = ready - due
        credit[index] = acquired - ready
    }

    fun submitted(index: Int, elapsed: Long) { submit[index] = elapsed }

    fun printStats(round: String) {
        val gc = gcMillis() - gcStart
        fun p99(values: LongArray): Long {
            values.sort()
            return values[(frames - 1) * 99 / 100] / 1000
        }
        println("round=$round frames=$frames late_p99_us=${p99(late)} credit_p99_us=${p99(credit)} " +
            "credit_total_us=${credit.sum() / 1000} submit_p99_us=${p99(submit)} " +
            "submit_total_us=${submit.sum() / 1000} jvm_gc_ms=$gc")
    }
}

private fun viaSidecar(channel: io.grpc.ManagedChannel, schema: Int, sent: LongArray,
                       confirmed: LongArray, admission: LongArray?, timing: SenderTiming?) {
    val done = CompletableFuture<Unit>()
    val credits = Semaphore(window)
    var next = 0
    val receipts = object : StreamObserver<Receipt> {
        override fun onNext(value: Receipt) {
            if (value.sequence != next || value.count != minOf(batch, count - next) || next >= count) {
                onError(IllegalStateException("Invalid receipt at $next"))
                return
            }
            val now = System.nanoTime()
            repeat(value.count) {
                confirmed[next] = now - sent[next]
                next++
            }
            credits.release(value.count)
        }
        override fun onError(t: Throwable) {
            done.completeExceptionally(t)
            credits.release(window)
        }
        override fun onCompleted() { done.complete(Unit) }
    }
    val stream = LoopGrpc.newStub(channel).withWaitForReady()
        .withDeadlineAfter(180, TimeUnit.SECONDS).publish(receipts)
    for (i in 0 until count step batch) {
        val n = minOf(batch, count - i)
        if (rate > 0) pace(sent[i + n - 1])
        val ready = if (timing != null) System.nanoTime() else 0L
        check(credits.tryAcquire(n, 90, TimeUnit.SECONDS))
        if (done.isDone) { done.get(); error("Premature completion") }
        if (admission != null) {
            val now = System.nanoTime()
            timing?.admitted(i / batch, sent[i + n - 1], ready, now)
            for (j in i until i + n) admission[j] = now - sent[j]
        }
        val frame = Frame.newBuilder().setSequence(i).setSchemaId(schema)
        for (j in i until i + n) {
            if (rate == 0) sent[j] = System.nanoTime()
            frame.addRecords(ByteString.copyFrom(source, j * size, size))
        }
        val message = frame.build()
        val beforeSend = if (timing != null) System.nanoTime() else 0L
        stream.onNext(message)
        timing?.submitted(i / batch, System.nanoTime() - beforeSend)
    }
    stream.onCompleted()
    done.get(185, TimeUnit.SECONDS)
    check(next == count)
}

private fun direct(channel: io.grpc.ManagedChannel, schema: Int, round: String, mode: String) {
    val setup = Setup.newBuilder().setCount(count).setSize(size).setSchemaId(schema).build()
    val stats = LoopGrpc.newBlockingStub(channel).withWaitForReady()
        .withDeadlineAfter(180, TimeUnit.SECONDS).direct(setup)
    println("round=$round mode=$mode-confirm records=$count datum_bytes=$size records_per_sec=${stats.rate} " +
        "p50_us=${stats.p50} p95_us=${stats.p95} p99_us=${stats.p99}")
}

// Includes the JVM and any colocated Go process, excluding Kafka and Registry.
// Unsupported cgroup versions report -1 instead of a fictitious zero.
private fun cpuMicros(): Long = runCatching {
    File("/sys/fs/cgroup/cpu.stat").readLines().first { it.startsWith("usage_usec ") }
        .substringAfter(' ').trim().toLong()
}.getOrDefault(-1L)

private fun peakBytes(): Long = runCatching {
    File("/sys/fs/cgroup/memory.peak").readText().trim().toLong()
}.getOrDefault(-1L)

private val goPid = System.getenv("GO_BENCH_PID")?.toLongOrNull()

private fun goCpuUs(): Long = runCatching {
    ProcessHandle.of(checkNotNull(goPid)).orElseThrow().info()
        .totalCpuDuration().orElseThrow().toNanos() / 1000L
}.getOrDefault(-1L)

private fun goPeakKiB(): Long = runCatching {
    File("/proc/$goPid/status").readLines().first { it.startsWith("VmHWM:") }
        .substringAfter(':').trim().substringBefore(' ').toLong()
}.getOrDefault(-1L)

private fun kafkaRun(mode: String, channel: io.grpc.ManagedChannel?) {
    require(batch in 1..1024 && batch * size <= 2_000_000)
    require(rate == 0 || (rate in 10000..500000 && !mode.endsWith("-direct") && count <= rate * 60))
    val schema = schemaId()
    val config = mapOf("bootstrap.servers" to broker)
    Admin.create(config).use { admin ->
        try {
            admin.createTopics(listOf(NewTopic(topic, 6, 1.toShort()))).all().get(30, TimeUnit.SECONDS)
        } catch (e: ExecutionException) {
            if (e.cause !is TopicExistsException) throw e
        }
    }
    val producerConfig = config + mapOf("enable.idempotence" to "true", "acks" to "all",
        "linger.ms" to "5", "delivery.timeout.ms" to "60000")
    val client = if (channel == null) KafkaProducer(producerConfig, ByteArraySerializer(), ByteArraySerializer()) else null
    client.use { producer ->
        KafkaConsumer(config + ("enable.auto.commit" to "false"),
            ByteArrayDeserializer(), ByteArrayDeserializer()).use { consumer ->
            val partitions = consumer.partitionsFor(topic).map { TopicPartition(topic, it.partition()) }
            consumer.assign(partitions)
            val full = System.getenv("FULL_PATH") == "1"
            require(!diagnose || (full && channel != null && rate > 0))
            val deliveries = if (full && channel != null) {
                require(rate > 0 && !mode.endsWith("-direct") && readBatch in 1..1024 && readBatch * (size + 32) <= 3_000_000)
                val plan = ReadPlan.newBuilder().setRecordsPerRound(count)
                    .setRounds(warmups + runs).setBatch(readBatch)
                consumer.endOffsets(partitions).forEach { (tp, offset) -> plan.putStarts(tp.partition(), offset) }
                LoopGrpc.newBlockingStub(channel).withWaitForReady()
                    .withDeadlineAfter(300, TimeUnit.SECONDS).read(plan.build()).also {
                        check(it.next().valuesCount == 0) { "Missing assignment signal" }
                    }
            } else null
            rounds { round ->
                val starts = consumer.endOffsets(partitions)
                starts.forEach { (tp, offset) -> consumer.seek(tp, offset) }
                producer?.partitionsFor(topic)
                val sent = LongArray(count)
                val confirmed = LongArray(count)
                val received = LongArray(count)
                val seen = BooleanArray(count)
                val failure = java.util.concurrent.atomic.AtomicReference<Exception>()
                val admission = if (diagnose) LongArray(count) else null
                val timing = if (diagnose) SenderTiming() else null
                val goStart = if (diagnose) goCpuUs() else -1L
                val cpuStart = cpuMicros()
                val start = System.nanoTime()
                val localGo = mode.endsWith("-direct")
                if (rate > 0) {
                    for (i in sent.indices) sent[i] = start + i * 1_000_000_000L / rate
                }
                fun publish(): Long {
                    if (localGo) {
                        direct(checkNotNull(channel), schema, round, mode)
                    } else if (producer == null) {
                        viaSidecar(checkNotNull(channel), schema, sent, confirmed, admission, timing)
                    } else {
                        val credits = Semaphore(window)
                        repeat(count) { i ->
                            if (rate > 0 && i % batch == 0) pace(sent[minOf(i + batch, count) - 1])
                            check(credits.tryAcquire(90, TimeUnit.SECONDS))
                            if (rate == 0) sent[i] = System.nanoTime()
                            val bytes = ByteBuffer.allocate(size + 5).put(0.toByte()).putInt(schema)
                                .put(source, i * size, size).array()
                            val key = ByteBuffer.allocate(4).putInt(i % 1024).array()
                            producer.send(ProducerRecord(topic, key, bytes)) { _, error ->
                                if (error != null) failure.compareAndSet(null, error)
                                confirmed[i] = System.nanoTime() - sent[i]
                                credits.release()
                            }
                        }
                        producer.flush()
                        failure.get()?.let { throw it }
                    }
                    return System.nanoTime()
                }
                val publishing = if (rate > 0) CompletableFuture.supplyAsync { publish() }
                    else CompletableFuture.completedFuture(publish())
                // KafkaConsumer stays confined to this thread, even during concurrent publication.
                var maxOutstanding = 0L
                val drain = System.nanoTime()
                var total = 0
                fun verify(key: ByteArray, bytes: ByteArray) {
                    val buf = ByteBuffer.wrap(bytes)
                    check(bytes.size == size + 5 && buf.get() == 0.toByte() && buf.int == schema)
                    val id = DecoderFactory.get().binaryDecoder(bytes, 5, size, null).readLong()
                    require(id in 0L until count.toLong())
                    val i = id.toInt()
                    check(!seen[i] && key.size == 4 && ByteBuffer.wrap(key).int == i % 1024)
                    check(java.util.Arrays.equals(bytes, 5, bytes.size, source, i * size, (i + 1) * size))
                    seen[i] = true
                    if (!localGo) received[i] = System.nanoTime() - sent[i]
                    total++
                }
                fun sampleOutstanding() {
                    if (rate > 0) {
                        val due = minOf(count.toLong(), (System.nanoTime() - start) * rate / 1_000_000_000L + 1)
                        maxOutstanding = maxOf(maxOutstanding, due - total)
                    }
                }
                while (total < count) {
                    check(System.nanoTime() - drain < 120_000_000_000L) { "Timeout at $total/$count" }
                    if (publishing.isCompletedExceptionally) publishing.join()
                    if (deliveries != null) {
                        val frame = deliveries.next()
                        sampleOutstanding()
                        check(frame.valuesCount == minOf(readBatch, count - total) && frame.keysCount == frame.valuesCount)
                        repeat(frame.valuesCount) { i ->
                            verify(frame.getKeys(i).toByteArray(), frame.getValues(i).toByteArray())
                        }
                    } else {
                        val records = consumer.poll(Duration.ofMillis(250))
                        sampleOutstanding()
                        for (record in records) verify(record.key(), record.value())
                    }
                }
                val verifiedAt = System.nanoTime()
                val publishedAt = publishing.get(185, TimeUnit.SECONDS)
                if (full) {
                    val cpuEnd = cpuMicros()
                    val cpu = if (cpuStart >= 0 && cpuEnd >= cpuStart) cpuEnd - cpuStart else -1
                    println("round=$round cpu_us=$cpu container_peak_bytes=${peakBytes()}")
                }
                if (admission != null) {
                    val goEnd = goCpuUs()
                    timing?.printStats(round)
                    val goCpu = if (goStart >= 0 && goEnd >= goStart) goEnd - goStart else -1L
                    val after = LongArray(count) { received[it] - admission[it] }
                    check(after.all { it >= 0 })
                    admission.sort()
                    after.sort()
                    val p = (count - 1) * 99 / 100
                    println("round=$round read_batch=$readBatch go_cpu_us=$goCpu go_peak_kib=${goPeakKiB()} " +
                        "schedule_to_admit_p99_us=${admission[p] / 1000} admit_to_verify_p99_us=${after[p] / 1000}")
                }
                check(seen.all { it })
                val ends = consumer.endOffsets(partitions)
                check(partitions.sumOf { ends.getValue(it) - starts.getValue(it) } == count.toLong())
                if (!localGo) {
                    check(confirmed.all { it > 0 })
                    report(round, "$mode-confirm", start, confirmed, publishedAt)
                }
                if (rate > 0) {
                    println("round=$round target_rate=$rate peak_scheduled_outstanding=$maxOutstanding")
                    report(round, "$mode-concurrent", start, received, verifiedAt)
                } else {
                    println("round=$round drain_ms=${(verifiedAt - drain) / 1000000}")
                    if (!localGo) report(round, "$mode-publish-then-drain", start, received, verifiedAt)
                }
            }
            if (deliveries != null) check(!deliveries.hasNext()) { "Excess delivery frame" }
        }
    }
}

private fun loopback() {
    require(batch in 1..1024 && batch * size <= 2_000_000)
    val channel = ManagedChannelBuilder.forAddress("127.0.0.1", 7000).usePlaintext().build()
    try {
        rounds { round ->
            val done = CompletableFuture<Unit>()
            val slots = Semaphore(8)
            val sent = LongArray(count)
            val latency = LongArray(count)
            var received = 0
            val responses = object : StreamObserver<Frame> {
                override fun onNext(frame: Frame) {
                    try {
                        check(frame.sequence == received && frame.recordsCount == minOf(batch, count - received))
                        for (datum in frame.recordsList) {
                            check(datum == ByteString.copyFrom(source, received * size, size))
                            latency[received] = System.nanoTime() - sent[received]
                            received++
                        }
                        slots.release()
                    } catch (e: Exception) {
                        done.completeExceptionally(e)
                        slots.release()
                    }
                }
                override fun onError(t: Throwable) { done.completeExceptionally(t); slots.release() }
                override fun onCompleted() { done.complete(Unit) }
            }
            val stream = LoopGrpc.newStub(channel).withWaitForReady()
                .withDeadlineAfter(120, TimeUnit.SECONDS).exchange(responses)
            val start = System.nanoTime()
            for (i in 0 until count step batch) {
                check(slots.tryAcquire(30, TimeUnit.SECONDS))
                if (done.isDone) { done.get(); error("Early stream close") }
                val frame = Frame.newBuilder().setSequence(i)
                for (j in i until minOf(count, i + batch)) {
                    frame.addRecords(ByteString.copyFrom(source, j * size, size))
                    sent[j] = System.nanoTime()
                }
                stream.onNext(frame.build())
            }
            stream.onCompleted()
            done.get(125, TimeUnit.SECONDS)
            check(received == count)
            report(round, "loop-echo-batch-$batch", start, latency)
        }
    } finally {
        channel.shutdownNow()
    }
}

fun main(args: Array<String>) {
    verifyFixture()
    when (args.single()) {
        "worker" -> scaleWorker()
        "load" -> scaleLoad()
        "native" -> kafkaRun("native", null)
        "franz", "confluent", "franz-direct", "confluent-direct" -> {
            val channel = ManagedChannelBuilder.forAddress("127.0.0.1", 7000).usePlaintext().build()
            try { kafkaRun(args.single(), channel) } finally { channel.shutdownNow() }
        }
        "loop" -> loopback()
        else -> error("Unknown mode")
    }
}
