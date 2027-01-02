package pilot

import kotlinx.coroutines.Deferred
import kotlinx.coroutines.delay
import org.apache.avro.generic.GenericRecord
import pillion.RejectEvent
import java.security.MessageDigest

class Sending(val id: TestId, val value: PilotEvent?)
class Sent(val number: Int, val outcome: Char, val reason: String)

/** The same work through Pillion or through a native Kafka client. */
interface Client : AutoCloseable {
    val name: String
    /** Publishes what [next] returns until it returns null, and reports every receipt. */
    suspend fun publish(version: Int, next: suspend () -> Sending?, receipt: (Sent) -> Unit)
    suspend fun consume(drain: Deferred<Unit>, handler: Handler)
    fun ready(): Boolean
}

const val NO_VALUE = "null"
/** What the publisher and every reader write down about an event, to compare it. */
fun shape(version: Int, size: Int) = "$version/$size"

fun fingerprint(vararg parts: ByteArray?): String {
    val hash = MessageDigest.getInstance("SHA-256")
    for (part in parts) { // The length keeps the parts apart, and null from empty.
        hash.update("${part?.size}:".encodeToByteArray())
        if (part != null) hash.update(part)
    }
    return java.util.HexFormat.of().formatHex(hash.digest(), 0, 8)
}

/** The business effect of this application is a line in a journal. */
class Handler(private val journal: Journal, private val control: Control, val countOnly: Boolean) {
    /** [version] is the schema version that the event was written with. */
    suspend fun test(id: TestId, key: ByteArray?, value: PilotEvent?, version: Int?, partition: Int? = null, offset: Long? = null) {
        val orders = control.current()
        if (id.number == orders.fail) throw IllegalStateException("Told to fail")
        if (id.number == orders.reject) throw RejectEvent("Told to reject")
        if (orders.delayMillis > 0) delay(orders.delayMillis)
        val seen = when {
            !id.key.encodeToByteArray().contentEquals(key) -> "wrong key"
            value == null -> NO_VALUE
            version == null || !value.isIntact(id, version) -> "damaged"
            else -> shape(version, value.text.length)
        }
        journal.write(id, Clock.next(), value?.sent ?: 0, seen, partition, offset)
    }

    /** For a real topic. Saves a fingerprint, never the contents. */
    fun count(source: String, id: String, key: ByteArray?, value: GenericRecord?, partition: Int? = null, offset: Long? = null) {
        val identity = name(source, id)
        val print = fingerprint(key, value?.toString()?.encodeToByteArray())
        if (partition == null) journal.write(identity, print, micros())
        else journal.write(identity, print, micros(), partition, requireNotNull(offset))
    }

    /** Only a native reader owning the entire topic can certify the cutoff. */
    fun caughtUp(positions: String?) {
        if (!countOnly || positions == cutoff) return
        if (positions == null) journal.write(PENDING) else journal.write(END, positions)
        cutoff = positions
    }
    private var cutoff: String? = null

    companion object {
        const val PENDING = "PENDING"
        const val END = "END"
        /** The name of an event that Pillion published. Its ID could say something about its contents. */
        fun name(source: String, id: String) = fingerprint(source.encodeToByteArray(), id.encodeToByteArray())
    }
}
