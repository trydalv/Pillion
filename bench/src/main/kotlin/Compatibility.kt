package bench

import org.apache.avro.Schema
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericDatumReader
import org.apache.avro.generic.GenericDatumWriter
import org.apache.avro.generic.GenericRecord
import org.apache.avro.io.DecoderFactory
import org.apache.avro.io.EncoderFactory
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.ByteArraySerializer
import java.io.ByteArrayOutputStream
import java.io.DataOutputStream
import java.io.File
import java.time.Duration
import java.util.concurrent.TimeUnit

/** Disposable interoperability benchmark. No SDK, gRPC client or shared serializer. */
object Compatibility {
    private const val topic = "compat-transfers"
    private const val broker = "kafka:29092"
    private const val native = "urn:fixture:jvm"
    private const val sdk = "urn:fixture:sdk"
    private val schemas = (1..2).associateWith { Schema.Parser().parse(File("fixtures/transfer-v$it.avsc")) }

    private data class Case(val version: Int, val index: Int) {
        val id = if (version == 0) "delete" else "v$version-$index"
        val key = when (index) {
            0 -> null
            1 -> byteArrayOf()
            2 -> byteArrayOf(0, -1, -128)
            3 -> "blåbær".encodeToByteArray()
            else -> "account-${index % 31}".encodeToByteArray()
        }
    }

    private val old = List(64) { Case(1, it) }
    private val newer = List(64) { Case(2, it) } + Case(0, 1)
    private val cases = (old + newer).associateBy { it.id }

    private fun encode(c: Case): ByteArray? {
        if (c.version == 0) return null
        val schema = schemas.getValue(c.version)
        val value = GenericData.Record(schema).apply {
            put("number", c.index.toLong())
            put("amount", 1000L + c.index)
            if (c.version == 2) put("currency", "EUR")
        }
        val out = ByteArrayOutputStream()
        out.write(0)
        DataOutputStream(out).writeInt(40 + c.version)
        val encoder = EncoderFactory.get().binaryEncoder(out, null)
        GenericDatumWriter<GenericRecord>(schema).write(value, encoder)
        encoder.flush()
        return out.toByteArray()
    }

    private fun produce(transactional: Boolean) {
        val config = mutableMapOf<String, Any>("bootstrap.servers" to broker, "acks" to "all",
            "max.block.ms" to 30000, "delivery.timeout.ms" to 45000)
        if (transactional) config["transactional.id"] = "compat-writer"
        KafkaProducer(config, ByteArraySerializer(), ByteArraySerializer()).use { producer ->
            fun send(c: Case, id: String = c.id) {
                val record = ProducerRecord<ByteArray, ByteArray>(topic, c.key, encode(c))
                record.headers().add("tag", null).add("tag", byteArrayOf()).add("tag", byteArrayOf(0, -1))
                    .add("sidecar.source", native.encodeToByteArray()).add("sidecar.event-id", id.encodeToByteArray())
                producer.send(record).get(50, TimeUnit.SECONDS)
            }
            if (transactional) {
                producer.initTransactions()
                producer.beginTransaction()
                send(newer.first(), "aborted")
                producer.abortTransaction()
                producer.beginTransaction()
                for (c in newer) send(c)
                producer.commitTransaction()
            } else {
                for (c in old) send(c)
            }
        }
    }

    private fun verifyValue(c: Case, record: ConsumerRecord<ByteArray, ByteArray>) {
        check(c.key.contentEquals(record.key())) { "Changed key for ${c.id}" }
        val tags = record.headers().headers("tag").map { it.value() }
        check(tags.size == 3 && tags[0] == null && byteArrayOf().contentEquals(tags[1]) &&
            byteArrayOf(0, -1).contentEquals(tags[2])) { "Changed repeated headers" }
        val bytes = record.value()
        check(encode(c).contentEquals(bytes)) { "Changed wire value for ${c.id}" }
        if (c.version == 0) return
        for ((version, reader) in schemas) {
            val decoder = DecoderFactory.get().binaryDecoder(bytes, 5, bytes.size - 5, null)
            val row = GenericDatumReader<GenericRecord>(schemas.getValue(c.version), reader).read(null, decoder)
            check(decoder.isEnd && row["number"] == c.index.toLong() && row["amount"] == 1000L + c.index)
            if (version == 1) check(row.schema.getField("currency") == null)
            else check(row["currency"].toString() == if (c.version == 1) "NOK" else "EUR")
        }
    }

    private fun verify(committed: Boolean) {
        val isolation = if (committed) "read_committed" else "read_uncommitted"
        val config = mapOf("bootstrap.servers" to broker, "group.id" to "compat-ledger",
            "enable.auto.commit" to "false", "isolation.level" to isolation)
        KafkaConsumer(config, ByteArrayDeserializer(), ByteArrayDeserializer()).use { reader ->
            val partitions = (0 until 7).map { TopicPartition(topic, it) }.toSet()
            // Direct assignment never joins the SDK group. Read its offsets without writing any.
            reader.assign(partitions)
            reader.seekToBeginning(partitions)
            val ends = reader.endOffsets(partitions)
            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(45)
            val seen = mutableMapOf<Pair<String, String>, Int>()
            val progress = mutableMapOf<TopicPartition, Long>()
            val byKey = mutableMapOf<List<Byte>, Int>()
            var aborted = 0
            while (partitions.any { reader.position(it) < ends.getValue(it) }) {
                check(System.nanoTime() < deadline) { "Consumer did not reach the captured end positions" }
                for (record in reader.poll(Duration.ofMillis(250))) {
                    fun header(name: String) = record.headers().headers(name).single().value().decodeToString()
                    val source = header("sidecar.source")
                    val id = header("sidecar.event-id")
                    check(source == native || source == sdk)
                    if (id == "aborted") {
                        check(!committed && source == native)
                        aborted++
                        continue
                    }
                    val c = cases.getValue(id)
                    check(seen.put(source to id, record.partition()) == null) { "Repeated $source/$id" }
                    verifyValue(c, record)
                    c.key?.let {
                        val previous = byKey.putIfAbsent(it.toList(), record.partition())
                        check(previous == null || previous == record.partition()) { "Key moved at $source/$id" }
                    }
                    progress[TopicPartition(topic, record.partition())] = record.offset() + 1
                }
            }
            check(aborted == if (committed) 0 else 1)
            check(seen.size == 2 * cases.size && progress.keys == partitions)
            for (c in cases.values) {
                val a = seen.getValue(native to c.id)
                val b = seen.getValue(sdk to c.id)
                if (c.key != null) check(a == b) { "Partition mismatch for ${c.id}" }
            }
            if (committed) {
                val offsets = reader.committed(partitions)
                for ((tp, position) in progress) {
                    check(offsets[tp]?.offset() == position) { "Group did not commit the last visible record in $tp" }
                }
                println("PARTITION_OK pairs=${cases.size} keyed=${cases.values.count { it.key != null }} " +
                    "distinct_keys=${byKey.size} partitions=${progress.size} verified=${seen.size}")
            } else println("JVM_CONTROL_OK aborted=$aborted")
        }
    }

    @JvmStatic fun main(args: Array<String>) {
        when (args.single()) {
            "old" -> produce(false)
            "new" -> produce(true)
            "verify" -> {
                verify(false)
                verify(true)
            }
            else -> error("Unknown fixture phase")
        }
    }
}
