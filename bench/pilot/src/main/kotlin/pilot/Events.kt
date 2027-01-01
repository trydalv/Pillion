package pilot

import org.apache.avro.Schema
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericRecord
import java.io.File
import java.time.Instant

/** What an event is, without its value. It travels in a header, so a tombstone has it too. */
data class TestId(val run: String, val number: Int, val keys: Int) {
    val keyIndex get() = number % keys
    val key get() = "key-$keyIndex"
    override fun toString() = "$run/$number/$keys"

    companion object {
        const val HEADER = "pilot-id"
        fun parse(text: String): TestId {
            val (run, number, keys) = text.split('/')
            return TestId(run, number.toInt(), keys.toInt())
        }
    }
}

data class PilotEvent(
    val run: String, val number: Long, val sent: Long, val text: String,
    val ratio: Double, val even: Boolean, val note: String?, val channel: String
) {
    fun record(schema: Schema): GenericRecord = GenericData.Record(schema).apply {
        put("run", run)
        put("number", number)
        put("sent", sent)
        put("text", text)
        put("ratio", ratio)
        put("even", even)
        put("note", note)
        if (schema.getField("channel") != null) put("channel", channel)
    }

    /** Everything except the time follows from the run and the number, so the reader can check it. */
    fun isIntact(id: TestId) = copy(sent = 0) ==
        create(id, 0, text.length, if (channel == "none") 1 else 2)

    companion object {
        fun create(id: TestId, sent: Long, size: Int, version: Int) = PilotEvent(
            id.run, id.number.toLong(), sent, text(id.number, size), id.number / 7.0, id.number % 2 == 0,
            if (id.number % 3 == 0) null else "æøå ${id.number}", if (version == 1) "none" else "channel ${id.number % 5}"
        )

        fun from(record: GenericRecord) = PilotEvent(
            record["run"].toString(), record["number"] as Long, record["sent"] as Long, record["text"].toString(),
            record["ratio"] as Double, record["even"] as Boolean, record["note"]?.toString(),
            if (record.schema.getField("channel") == null) "none" else record["channel"].toString()
        )

        // About a quarter is random, so that it compresses roughly like ordinary data.
        private fun text(number: Int, size: Int): String {
            val random = java.util.Random(number.toLong())
            return buildString(size) {
                while (length < size) {
                    repeat(4) { if (length < size) append('a' + random.nextInt(26)) }
                    append("ordinary text".take(minOf(12, size - length)))
                }
            }
        }
    }
}

/** The files 1.avsc, 2.avsc and so on. Their text must be exactly what Schema Registry returns. */
class Schemas(directory: File, private val name: String, only: Set<Int> = emptySet()) {
    val byVersion: Map<Int, String> = directory.listFiles { f -> f.name.matches(Regex("""\d+\.avsc""")) }.orEmpty()
        .associate { it.name.substringBefore('.').toInt() to it.readText().trimEnd('\r', '\n') }
        .filterKeys { only.isEmpty() || it in only }.toSortedMap()
    val latest = requireNotNull(byVersion.keys.maxOrNull()) { "No files such as 1.avsc in $directory" }
    val byWriter = byVersion.mapKeys { writer(it.key) }
    fun writer(version: Int) = "$name/$version"
}

fun micros(): Long = Instant.now().let { it.epochSecond * 1_000_000 + it.nano / 1000 }
