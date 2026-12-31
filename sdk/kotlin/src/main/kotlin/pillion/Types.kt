package pillion

import com.google.protobuf.ByteString
import org.apache.avro.Schema
import org.apache.avro.generic.GenericDatumReader
import org.apache.avro.generic.GenericDatumWriter
import org.apache.avro.generic.GenericRecord
import org.apache.avro.io.DecoderFactory
import org.apache.avro.io.EncoderFactory
import sidecar.v1.Event
import sidecar.v1.Header
import java.io.ByteArrayOutputStream
import java.security.MessageDigest
import java.util.HexFormat

data class Attribute(val name: String, val value: ByteArray?)
data class Outgoing<T : Any>(
    val id: String, val value: T?, val key: ByteArray? = null,
    val headers: List<Attribute> = emptyList()
)
/** [attempt] starts at 1. An older sidecar does not report it, so it stays 1. */
data class Incoming<T : Any>(
    val source: String, val id: String, val value: T?, val key: ByteArray?,
    val headers: List<Attribute>, val writer: String?, val attempt: Int = 1
)
enum class Outcome { PUBLISHED, REJECTED, UNKNOWN }
data class Receipt(val id: String, val outcome: Outcome, val reason: String, val retryable: Boolean)
enum class Decision { SUCCESS, RETRY, REJECT }

/** Try this event again. Any other exception does the same. */
class RetryEvent(message: String? = null, cause: Throwable? = null) : Exception(message, cause)

/** Do not try this event again. It goes to quarantine if that is configured. Otherwise the subscription stops. */
class RejectEvent(message: String? = null, cause: Throwable? = null) : Exception(message, cause)

/**
 * The subscription stopped because a handler failed on the last attempt or rejected an event.
 * The cause is the handler's own exception, or null if a batch handler returned a [Decision].
 */
class HandlerFailed(message: String, val eventId: String, cause: Throwable?) : Exception(message, cause)

interface Codec<T : Any> {
    val writer: String
    fun encode(value: T): ByteArray
    fun decode(writer: String, bytes: ByteArray): T
}

/** Uses immutable catalog references. Factories are per call so parallel handlers can share a codec. */
class AvroCodec<T : Any> private constructor(
    override val writer: String,
    schemas: Map<String, Schema>,
    private val toRecord: (T) -> GenericRecord,
    private val fromRecord: (GenericRecord) -> T,
    internal val catalogDigest: String?
) : Codec<T> {
    /** Parsed schemas cannot prove the original registry bytes. For unpinned local peers only. */
    constructor(
        writer: String, schemas: Map<String, Schema>,
        toRecord: (T) -> GenericRecord, fromRecord: (GenericRecord) -> T
    ) : this(writer, schemas, toRecord, fromRecord, null)

    companion object {
        /** Parse and fingerprint the very same registry strings, once at startup. */
        fun <T : Any> fromSchemaJson(
            writer: String, schemas: Map<String, String>,
            toRecord: (T, Schema) -> GenericRecord, fromRecord: (GenericRecord) -> T
        ): AvroCodec<T> {
            val snapshot = schemas.toMap()
            require(snapshot.isNotEmpty() && snapshot.keys.none { it.isEmpty() })
            val hex = HexFormat.of()
            val hash = MessageDigest.getInstance("SHA-256")
            fun digest(text: String) = hex.formatHex(hash.digest(text.encodeToByteArray(throwOnInvalidSequence = true)))
            val lines = snapshot.map { (ref, json) ->
                hex.formatHex(ref.encodeToByteArray(throwOnInvalidSequence = true)) + "=" + digest(json) + "\n"
            }
            val fingerprint = digest(lines.sorted().joinToString(""))
            val parsed = snapshot.mapValues { Schema.Parser().parse(it.value) }
            val current = parsed.getValue(writer)
            return AvroCodec(writer, parsed, { toRecord(it, current) }, fromRecord, fingerprint)
        }
    }

    private val catalog = schemas.toMap()
    private val current = catalog.getValue(writer)

    override fun encode(value: T): ByteArray {
        val record = toRecord(value)
        require(record.schema == current) { "Record schema differs from writer" }
        val out = ByteArrayOutputStream()
        val encoder = EncoderFactory.get().binaryEncoder(out, null)
        GenericDatumWriter<GenericRecord>(current).write(record, encoder)
        encoder.flush()
        return out.toByteArray()
    }

    override fun decode(writer: String, bytes: ByteArray): T {
        val decoder = DecoderFactory.get().binaryDecoder(bytes, null)
        val record = GenericDatumReader<GenericRecord>(catalog.getValue(writer), current).read(null, decoder)
        require(decoder.isEnd) { "Trailing Avro data" }
        return fromRecord(record)
    }
}

internal fun <T : Any> Outgoing<T>.wire(codec: Codec<T>): Event {
    val b = Event.newBuilder().setId(id)
    key?.let { b.setKey(ByteString.copyFrom(it)) }
    value?.let { b.setWriter(codec.writer).setPayload(ByteString.copyFrom(codec.encode(it))) }
    for (h in headers) {
        val header = Header.newBuilder().setName(h.name)
        h.value?.let { header.setValue(ByteString.copyFrom(it)) }
        b.addHeaders(header)
    }
    return b.build()
}

internal fun <T : Any> Event.read(codec: Codec<T>, attempt: Int = 1): Incoming<T> {
    require(source.isNotEmpty() && id.isNotEmpty() && hasPayload() == writer.isNotEmpty())
    return Incoming(source, id, if (hasPayload()) codec.decode(writer, payload.toByteArray()) else null,
        if (hasKey()) key.toByteArray() else null,
        headersList.map { Attribute(it.name, if (it.hasValue()) it.value.toByteArray() else null) },
        writer.ifEmpty { null }, attempt.coerceAtLeast(1))
}
