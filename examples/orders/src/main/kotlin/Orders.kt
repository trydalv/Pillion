import java.io.File
import java.util.UUID
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.runBlocking
import org.apache.avro.generic.GenericData
import pillion.AvroCodec
import pillion.Messaging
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
    val orders = List(3) { Order("order-${UUID.randomUUID().toString().take(4)}", 100L * (it + 1)) }
    Messaging("shop-v1", port = 7070).use { messaging ->
        for (order in orders) {
            // The same ID if you send this event again, and a new one for every other event.
            val event = Outgoing("${order.id}-created", order, key = order.id.encodeToByteArray())
            val receipt = messaging.publish("orders", orderCodec, event)
            println("${receipt.outcome} ${receipt.id}")
        }

        // A service runs until it is stopped. This example ends after its own orders.
        val waiting = orders.map { "${it.id}-created" }.toMutableSet()
        val done = CompletableDeferred<Unit>()
        messaging.subscribe("billing", orderCodec, drain = done) { event ->
            println("Handled ${event.id}: ${event.value}")
            waiting -= event.id
            if (waiting.isEmpty()) done.complete(Unit)
        }
    }
}
