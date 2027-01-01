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

/** The business effect of this application is a line in a journal. */
class Handler(private val journal: Journal, private val control: Control, private val countOnly: Boolean) {
    suspend fun test(id: TestId, value: PilotEvent?, partition: Int? = null, offset: Long? = null) {
        val orders = control.current()
        if (id.number == orders.fail) throw IllegalStateException("Told to fail")
        if (id.number == orders.reject) throw RejectEvent("Told to reject")
        if (orders.delayMillis > 0) delay(orders.delayMillis)
        val state = if (value == null || value.isIntact(id)) "ok" else "damaged"
        journal.write(id, Clock.next(), value?.sent ?: 0, state, partition, offset)
    }

    /** For a real topic. Only a fingerprint is saved, never the contents. */
    suspend fun count(place: String, key: ByteArray?, value: GenericRecord?) {
        val orders = control.current()
        if (orders.delayMillis > 0) delay(orders.delayMillis)
        val hash = MessageDigest.getInstance("SHA-256")
        hash.update(key ?: byteArrayOf(0))
        hash.update((value?.toString() ?: "").encodeToByteArray())
        journal.write(place, java.util.HexFormat.of().formatHex(hash.digest()))
    }

    val counts get() = countOnly
}
