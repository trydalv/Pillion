package pilot

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.flow
import org.apache.avro.generic.GenericRecord
import pillion.*

class PillionClient(
    catalog: String, private val destination: String, private val subscription: String,
    private val order: String, private val concurrency: Int, private val schemas: Schemas
) : Client {
    override val name = "pillion"
    private val messaging = Messaging(catalog)
    private fun codec(version: Int) = AvroCodec.fromSchemaJson<PilotEvent>(
        schemas.writer(version), schemas.byWriter, { event, schema -> event.record(schema) }, PilotEvent::from
    )

    override suspend fun publish(version: Int, next: suspend () -> Sending?, receipt: (Sent) -> Unit) {
        val codec = codec(version)
        var more = true
        while (more) {
            val events = flow {
                while (true) {
                    val event = next()
                    if (event == null) {
                        more = false
                        break
                    }
                    emit(Outgoing(event.id.number.toString().let { "${event.id.run}-$it" }, event.value,
                        event.id.key.encodeToByteArray(), listOf(Attribute(TestId.HEADER, event.id.toString().encodeToByteArray()))))
                }
            }
            try {
                messaging.publishAll(destination, codec, events).collect {
                    val outcome = when (it.outcome) {
                        Outcome.PUBLISHED -> 'P'
                        Outcome.REJECTED -> 'X'
                        Outcome.UNKNOWN -> 'U'
                    }
                    receipt(Sent(it.id.substringAfterLast('-').toInt(), outcome, it.reason))
                }
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                // The sidecar restarted or Kafka was away. Go on with the next event.
                println("Publishing was interrupted: ${e.message}")
                delay(1000)
            }
        }
    }

    override suspend fun consume(drain: Deferred<Unit>, handler: Handler) {
        if (handler.countOnly) {
            val codec = AvroCodec.fromSchemaJson<GenericRecord>(schemas.writer(schemas.latest), schemas.byWriter,
                { _, _ -> error("This mode does not publish") }, { it })
            subscribe(codec, drain) { event ->
                // Without an ID of its own, an event is called topic/partition/offset.
                val name = if (event.source == "kafka") event.id.substringAfter('/') else Handler.name(event.source, event.id)
                handler.count(name, event.key, event.value)
            }
        } else subscribe(codec(schemas.latest), drain) { event ->
            val id = event.headers.firstOrNull { it.name == TestId.HEADER }?.value
                ?: throw RejectEvent("Not written by the test application")
            handler.test(TestId.parse(id.decodeToString()), event.key, event.value, event.writer?.substringAfterLast('/')?.toInt())
        }
    }

    private suspend fun <T : Any> subscribe(codec: Codec<T>, drain: Deferred<Unit>, handle: suspend (Incoming<T>) -> Unit) =
        when (order) {
            "key" -> messaging.subscribe(subscription, codec, EventOrder.KEY, concurrency, drain, handle)
            "partition" -> messaging.subscribe(subscription, codec, EventOrder.PARTITION, concurrency, drain, handle)
            else -> messaging.subscribe(subscription, codec, concurrency, drain, handle)
        }

    override fun ready() = messaging.subscriptionStates.value[subscription] == SubscriptionState.OPEN
    override fun close() = messaging.close()
}
