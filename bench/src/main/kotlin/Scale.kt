package bench

import io.grpc.ManagedChannelBuilder
import io.grpc.stub.StreamObserver
import org.apache.avro.io.DecoderFactory
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArraySerializer
import java.io.File
import java.io.FileOutputStream
import java.nio.ByteBuffer
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference

private const val partitions = 12
private const val datum = 256
private val name = System.getenv("SCALE_TOPIC").also {
    require(it.matches(Regex("m1-scale-[a-f0-9]{12}")))
}
private val group = "$name-workers"
private val ledger = File("/ledger", name)
private val crashTest = System.getenv("CRASH") == "1"
private val events = source.size / datum
private val props = mapOf("bootstrap.servers" to "kafka:29092")

// Each container owns a separate log. The driver reconciles first delivery
// across all logs, including a worker that died before acknowledging a batch.
internal fun scaleWorker() {
    val schema = schemaId(name)
    ledger.mkdirs()
    val id = System.getenv("HOSTNAME")
    val done = CompletableFuture<Unit>()
    val channel = ManagedChannelBuilder.forAddress("127.0.0.1", 7000).usePlaintext().build()
    val workerLog = File(ledger, "$id.bin")
    FileOutputStream(workerLog, true).use { output ->
        lateinit var reply: StreamObserver<Receipt>
        val handler = object : StreamObserver<Delivery> {
            override fun onNext(frame: Delivery) {
                try {
                    val n = frame.valuesCount
                    check(n in 1..1024 && n == frame.keysCount)
                    val log = ByteBuffer.allocate(n * 12)
                    var eligible = false
                    repeat(n) { index ->
                        val bytes = frame.getValues(index).toByteArray()
                        val header = ByteBuffer.wrap(bytes)
                        check(bytes.size == datum + 5 && header.get() == 0.toByte() && header.int == schema)
                        val key = frame.getKeys(index).asReadOnlyByteBuffer().int
                        val number = DecoderFactory.get().binaryDecoder(bytes, 5, datum, null).readLong()
                        require(number in 0L until events.toLong())
                        val i = number.toInt()
                        check(key == i % partitions)
                        check(java.util.Arrays.equals(bytes, 5, bytes.size, source, i * datum, (i + 1) * datum))
                        log.putInt(i).putLong(System.currentTimeMillis())
                        if (i >= events / 2) eligible = true
                    }
                    output.write(log.array())
                    if (crashTest && eligible && File(ledger, "crashed").createNewFile()) {
                        output.fd.sync()
                        File(ledger, "failure").writeText("$id ${System.currentTimeMillis()}")
                        // Only the disposable benchmark container, after recording work and before ACK.
                        Runtime.getRuntime().halt(42)
                    }
                    reply.onNext(Receipt.newBuilder().setSequence(frame.sequence).setCount(n).build())
                } catch (failure: Exception) {
                    done.completeExceptionally(failure)
                }
            }
            override fun onError(t: Throwable) { done.completeExceptionally(t) }
            override fun onCompleted() { done.complete(Unit) }
        }
        try {
            reply = LoopGrpc.newStub(channel).withWaitForReady()
                .withDeadlineAfter(240, TimeUnit.SECONDS).work(handler)
            reply.onNext(Receipt.getDefaultInstance())
            done.get(245, TimeUnit.SECONDS)
        } finally {
            channel.shutdownNow()
        }
    }
}

private fun awaitAssignment(admin: Admin, replicas: Int) {
    val deadline = System.nanoTime() + 90_000_000_000L
    var stable = 0
    while (System.nanoTime() < deadline) {
        val members = try {
            admin.describeConsumerGroups(listOf(group)).all().get(5, TimeUnit.SECONDS)
                .getValue(group).members()
        } catch (ex: java.util.concurrent.ExecutionException) {
            if (ex.cause !is org.apache.kafka.common.errors.GroupIdNotFoundException) throw ex
            emptyList()
        }
        val assigned = members.map { it.assignment().topicPartitions().map { tp -> tp.partition() }.sorted() }
        if (members.size == replicas && assigned.all { it.size == partitions / replicas } &&
            assigned.flatten().sorted() == (0 until partitions).toList()) {
            if (++stable >= 3) {
                println("members=$replicas assignments=$assigned")
                return
            }
        } else stable = 0
        Thread.sleep(500)
    }
    error("Timed out waiting for $replicas workers")
}

internal fun scaleLoad() {
    val replicas = System.getenv("REPLICAS").toInt()
    val rate = System.getenv("RATE").toInt()
    require(replicas in listOf(1,2,4,6) && events % partitions == 0 && rate > 0)
    val schema = schemaId(name)
    Admin.create(props).use { admin ->
        awaitAssignment(admin, replicas)
        val config = props + mapOf("enable.idempotence" to "true", "acks" to "all", "linger.ms" to "5")
        KafkaProducer(config, ByteArraySerializer(), ByteArraySerializer()).use { producer ->
            check(producer.partitionsFor(name).size == partitions)
            val failure = AtomicReference<Exception>()
            val start = System.currentTimeMillis()
            val origin = System.nanoTime()
            repeat(events) { i ->
                if (i % 64 == 0) pace(origin + i * 1_000_000_000L / rate)
                val p = i % partitions
                val key = ByteBuffer.allocate(4).putInt(p).array()
                val bytes = ByteBuffer.allocate(datum + 5).put(0.toByte()).putInt(schema)
                    .put(source, i * datum, datum).array()
                producer.send(ProducerRecord(name, p, key, bytes)) { _, err ->
                    if (err != null) failure.compareAndSet(null, err)
                }
            }
            producer.flush()
            failure.get()?.let { throw it }
            val publishMs = System.currentTimeMillis() - start
            val deadline = System.nanoTime() + 90_000_000_000L
            var peak = 0L
            while (true) {
                val offsets = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata()
                    .get(10, TimeUnit.SECONDS)
                val remaining = (0 until partitions).sumOf { p ->
                    val offset = offsets[TopicPartition(name, p)]?.offset() ?: 0L
                    check(offset in 0L..(events / partitions).toLong())
                    events / partitions - offset
                }
                peak = maxOf(peak, remaining)
                if (remaining == 0L) break
                check(System.nanoTime() < deadline) { "Timed out with $remaining uncommitted" }
                Thread.sleep(250)
            }
            val commitMs = System.currentTimeMillis() - start
            if (crashTest) awaitAssignment(admin, replicas - 1)
            reconcile(start, rate, replicas, publishMs, commitMs, peak)
        }
    }
}

private fun reconcile(start: Long, rate: Int, replicas: Int, publishMs: Long, commitMs: Long, lag: Long) {
    val first = LongArray(events) { Long.MAX_VALUE }
    var duplicates = 0
    val logs = ledger.listFiles()!!.filter { it.extension == "bin" }
    check(logs.size == replicas)
    var recovery = -1L
    val failure = if (crashTest) File(ledger, "failure").readText().split(" ") else null
    val owners = HashMap<Int,String>()
    logs.forEach { file ->
        val input = ByteBuffer.wrap(file.readBytes())
        require(input.remaining() % 12 == 0)
        val attempts = input.remaining() / 12
        val owned = sortedSetOf<Int>()
        val lastId = IntArray(partitions) { -1 }
        var lastAt = start
        while (input.hasRemaining()) {
            val id = input.int
            val at = input.long
            val p = id % partitions
            if (!crashTest) {
                check(owners.getOrPut(p) { file.name } == file.name)
                check(id > lastId[p])
            }
            owned.add(p)
            lastId[p] = id
            lastAt = maxOf(lastAt, at)
            if (first[id] != Long.MAX_VALUE) {
                duplicates++
                if (failure != null) recovery = maxOf(recovery, maxOf(at, first[id]) - failure[1].toLong())
            }
            first[id] = minOf(first[id], at)
        }
        if (!crashTest) check(owned.size == partitions / replicas)
        println("worker=${file.nameWithoutExtension} partitions=$owned attempts=$attempts attempts_per_sec=${attempts*1000L/maxOf(1L,lastAt-start)}")
    }
    val missing = first.count { it == Long.MAX_VALUE }
    check(missing == 0) { "Lost $missing events" }
    check(if (crashTest) File(ledger,"crashed").exists() && duplicates > 0 else duplicates == 0)
    val latency = LongArray(events) { first[it] - start - (it / 64 * 64L) * 1000 / rate }
    latency.sort()
    val elapsed = first.maxOrNull()!! - start
    check(elapsed > 0 && latency.first() >= -2) { "Inconsistent container clocks" }
    println("scale replicas=$replicas crash=$crashTest target=$rate verified=$events missing=$missing " +
        "duplicates=$duplicates verified_per_sec=${events * 1000L / elapsed} p50_ms=${latency[events/2]} " +
        "p99_ms=${latency[events*99/100]} publish_ms=$publishMs commit_ms=$commitMs post_flush_lag_max=$lag last_replay_after_crash_ms=$recovery")
}
