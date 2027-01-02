package pilot

import kotlinx.coroutines.*
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.sync.withPermit
import org.apache.avro.Schema
import org.apache.avro.generic.GenericDatumReader
import org.apache.avro.generic.GenericDatumWriter
import org.apache.avro.generic.GenericRecord
import org.apache.avro.io.DecoderFactory
import org.apache.avro.io.EncoderFactory
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.errors.RecordTooLargeException
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.ByteArraySerializer
import pillion.RejectEvent
import java.io.ByteArrayOutputStream
import java.io.File
import java.nio.ByteBuffer
import java.time.Duration
import java.util.Properties

/** An ordinary Kafka client with the same work, for comparison and as an independent reader. */
class NativeClient(
    private val topic: String, private val group: String, private val order: String, private val concurrency: Int,
    private val schemas: Schemas, private val ids: Map<Int, Int>, private val settings: Properties
) : Client {
    override val name = "native"
    private val parsed = schemas.byVersion.mapValues { Schema.Parser().parse(it.value) }
    private val byId = ids.entries.associate { (version, id) -> id to parsed.getValue(version) }
    @Volatile private var joined = false

    private fun encode(event: PilotEvent, version: Int): ByteArray {
        val out = ByteArrayOutputStream()
        out.write(0)
        out.write(ByteBuffer.allocate(4).putInt(ids.getValue(version)).array())
        val encoder = EncoderFactory.get().binaryEncoder(out, null)
        GenericDatumWriter<GenericRecord>(parsed.getValue(version)).write(event.record(parsed.getValue(version)), encoder)
        encoder.flush()
        return out.toByteArray()
    }

    private fun decode(bytes: ByteArray): GenericRecord {
        val buffer = ByteBuffer.wrap(bytes)
        check(buffer.get() == 0.toByte()) { "Not Avro with a schema ID" }
        val id = buffer.getInt()
        val writer = checkNotNull(byId[id]) { "Schema ID $id is not configured" }
        val decoder = DecoderFactory.get().binaryDecoder(bytes, 5, bytes.size - 5, null)
        return GenericDatumReader<GenericRecord>(writer, parsed.getValue(schemas.latest)).read(null, decoder)
    }

    override suspend fun publish(version: Int, next: suspend () -> Sending?, receipt: (Sent) -> Unit) = withContext(Dispatchers.IO) {
        val config = Properties().apply {
            put("acks", "all")
            put("linger.ms", "1")
            putAll(settings)
        }
        KafkaProducer(config, ByteArraySerializer(), ByteArraySerializer()).use { producer ->
            while (true) {
                val event = next() ?: break
                val record = ProducerRecord(topic, event.id.key.encodeToByteArray(), event.value?.let { encode(it, version) })
                record.headers().add(TestId.HEADER, event.id.toString().encodeToByteArray())
                producer.send(record) { _, failure ->
                    receipt(when (failure) {
                        null -> Sent(event.id.number, 'P', "")
                        is RecordTooLargeException -> Sent(event.id.number, 'X', "EVENT_TOO_LARGE")
                        else -> Sent(event.id.number, 'U', failure.javaClass.simpleName)
                    })
                }
            }
        }
    }

    override suspend fun consume(drain: Deferred<Unit>, handler: Handler) = withContext(Dispatchers.IO) {
        val config = Properties().apply {
            put("group.id", group)
            put("enable.auto.commit", "false")
            put("isolation.level", "read_committed")
            put("auto.offset.reset", "earliest")
            putAll(settings)
        }
        KafkaConsumer(config, ByteArrayDeserializer(), ByteArrayDeserializer()).use { consumer ->
            // Both readers fingerprint the full identity. Resolve the topic ID only
            // for the independent read-only comparison, never from a caller header.
            val topicId = if (!handler.countOnly) null else Admin.create(settings).use { admin ->
                val id = admin.describeTopics(listOf(topic)).allTopicNames().get().getValue(topic).topicId()
                check(id.mostSignificantBits != 0L || id.leastSignificantBits != 0L) { "Missing topic ID" }
                "%016x%016x".format(id.mostSignificantBits, id.leastSignificantBits)
            }
            consumer.subscribe(listOf(topic))
            val limit = Semaphore(concurrency)
            while (!drain.isCompleted) {
                val page = consumer.poll(Duration.ofMillis(200))
                joined = consumer.assignment().isNotEmpty()
                if (!page.isEmpty) {
                    handler.caughtUp(null) // Invalidate the previous cutoff before processing a new page.
                    // Events of one lane run after each other, and the lanes run at the same time.
                    val lanes = page.groupBy { r ->
                        when {
                            order == "partition" -> r.partition()
                            order == "key" && r.key() != null -> r.partition() to ByteBuffer.wrap(r.key())
                            else -> r.partition() to r.offset()
                        }
                    }
                    coroutineScope {
                        for (lane in lanes.values) launch { for (record in lane) limit.withPermit {
                            // There is no quarantine here. Skip the event, so that both readers miss the same one.
                            try { handle(record, handler, topicId) } catch (_: RejectEvent) {}
                        } }
                    }
                    consumer.commitSync()
                }
                if (handler.countOnly) {
                    val owned = consumer.assignment().sortedBy { it.partition() }
                    val complete = joined && owned.size == consumer.partitionsFor(topic).size &&
                        owned.all { consumer.currentLag(it).orElse(1) == 0L }
                    handler.caughtUp(if (complete) owned.joinToString(",") { "${it.partition()}=${consumer.position(it)}" } else null)
                }
            }
        }
        joined = false
    }

    private suspend fun handle(record: ConsumerRecord<ByteArray?, ByteArray?>, handler: Handler, topicId: String?) {
        val value = record.value()?.let(::decode)
        if (handler.countOnly) {
            val (source, id) = identity(record, requireNotNull(topicId))
            return handler.count(source, id, record.key(), value, record.partition(), record.offset())
        }
        val id = checkNotNull(record.headers().lastHeader(TestId.HEADER)) { "Not written by the test application" }
        val version = record.value()?.let { bytes -> ids.entries.single { it.value == ByteBuffer.wrap(bytes).getInt(1) }.key }
        handler.test(TestId.parse(id.value().decodeToString()), record.key(), value?.let(PilotEvent::from), version, record.partition(), record.offset())
    }

    override fun ready() = joined
    override fun close() {}

    companion object {
        internal fun identity(record: ConsumerRecord<*, *>, topicId: String): Pair<String, String> {
            fun header(name: String): String? {
                val headers = record.headers().headers(name).toList()
                if (headers.isEmpty()) return null
                check(headers.size == 1) { "Duplicate identity header" }
                val bytes = checkNotNull(headers.single().value()) { "Null identity header" }
                check(bytes.isNotEmpty() && (name != "sidecar.event-id" || bytes.size <= 128)) { "Invalid identity header" }
                return bytes.decodeToString(throwOnInvalidSequence = true)
            }
            val id = header("sidecar.event-id")
            val source = header("sidecar.source")
            if (id == null && source == null) return "kafka" to "$topicId/${record.partition()}/${record.offset()}"
            check(source != null && id != null) { "Incomplete identity headers" }
            return source to id
        }

        /** With [credentials], a directory with the files key and secret, it signs in as the sidecar does. */
        fun settings(broker: String, credentials: File?) = Properties().apply {
            put("bootstrap.servers", broker)
            if (credentials != null) {
                fun read(name: String) = File(credentials, name).readText().trim().also {
                    require('"' !in it && '\\' !in it) { "Unexpected character in $name" }
                }
                put("security.protocol", "SASL_SSL")
                put("sasl.mechanism", "PLAIN")
                put("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required " +
                    "username=\"${read("key")}\" password=\"${read("secret")}\";")
            }
        }
    }
}
