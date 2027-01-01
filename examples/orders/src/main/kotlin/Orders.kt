import java.io.File
import java.util.UUID
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.avro.generic.GenericData
import pillion.AvroCodec
import pillion.EventOrder
import pillion.Messaging
import pillion.Outcome
import pillion.Outgoing

data class Order(val id: String, val total: Long)

// How an order becomes an Avro record and back. "order/1" is the name of the schema in sidecar.json.
val orderCodec = AvroCodec.fromSchemaJson(
    "order/1",
    mapOf("order/1" to File("order.avsc").readText()),
    { order: Order, schema -> GenericData.Record(schema).apply { put("id", order.id); put("total", order.total) } },
    { row -> Order(row["id"].toString(), row["total"] as Long) }
)

fun main() = runBlocking<Unit> {
    val orders = List(3) { Order("order-${UUID.randomUUID()}", 100L * (it + 1)) }
    Messaging("shop-v1", port = 7070).use { messaging ->
        for (order in orders) {
            // The same ID if you send this event again, and a new one for every other event.
            val event = Outgoing("${order.id}-created", order, key = order.id.encodeToByteArray())
            val receipt = messaging.publish("orders", orderCodec, event)
            println("${receipt.outcome} ${receipt.id}")
            // REJECTED means that Kafka does not have the event. After UNKNOWN, nobody knows.
            // A service decides what to do then. This example stops.
            check(receipt.outcome == Outcome.PUBLISHED) { "Kafka did not confirm the order: ${receipt.reason}" }
        }

        // A service runs until it is stopped. This example ends after its own orders, or after a minute.
        val waiting = orders.map { "${it.id}-created" }.toMutableSet()
        val done = CompletableDeferred<Unit>()
        withTimeout(60_000) {
            // KEY: stop if sidecar.json does not keep the order of events with the same key.
            messaging.subscribe("billing", orderCodec, EventOrder.KEY, drain = done) { event ->
                println("Handled ${event.value}")
                waiting -= event.id
                if (waiting.isEmpty()) done.complete(Unit)
            }
        }
    }
}
