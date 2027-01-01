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
            consumer.subscribe(listOf(topic))
            val limit = Semaphore(concurrency)
            while (!drain.isCompleted) {
                val page = consumer.poll(Duration.ofMillis(200))
                joined = consumer.assignment().isNotEmpty()
                if (!page.isEmpty) {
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
                            try { handle(record, handler) } catch (_: RejectEvent) {}
                        } }
                    }
                    consumer.commitSync()
                }
                if (joined && consumer.assignment().all { consumer.currentLag(it).orElse(1) == 0L }) handler.caughtUp()
            }
        }
        joined = false
    }

    private suspend fun handle(record: ConsumerRecord<ByteArray?, ByteArray?>, handler: Handler) {
        val value = record.value()?.let(::decode)
        if (handler.countOnly) {
            // Its own ID if Pillion published it, otherwise its place. PillionClient names it in the same way.
            fun header(name: String) = record.headers().lastHeader(name)?.value()?.decodeToString()
            val id = header("sidecar.event-id")
            val name = if (id == null) "${record.partition()}/${record.offset()}" else Handler.name("${header("sidecar.source")}", id)
            return handler.count(name, record.key(), value)
        }
        val id = checkNotNull(record.headers().lastHeader(TestId.HEADER)) { "Not written by the test application" }
        val version = record.value()?.let { bytes -> ids.entries.single { it.value == ByteBuffer.wrap(bytes).getInt(1) }.key }
        handler.test(TestId.parse(id.value().decodeToString()), record.key(), value?.let(PilotEvent::from), version, record.partition(), record.offset())
    }

    override fun ready() = joined
    override fun close() {}

    companion object {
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
