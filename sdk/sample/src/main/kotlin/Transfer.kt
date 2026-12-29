import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import org.apache.avro.Schema
import org.apache.avro.generic.GenericData
import sidecar.*
import java.io.File
import java.util.concurrent.ConcurrentHashMap

data class Transfer(val number: Long, val amount: Long, val currency: String)

fun main(args: Array<String>) = runBlocking {
    val schemas = (1..2).associate { "transfer/$it" to Schema.Parser().parse(File("fixtures/transfer-v$it.avsc")) }
    fun codec(v: Int): AvroCodec<Transfer> {
        val ref = "transfer/$v"
        return AvroCodec(ref, schemas, { transfer ->
            GenericData.Record(schemas.getValue(ref)).apply {
                put("number", transfer.number)
                put("amount", transfer.amount)
                if (v == 2) put("currency", transfer.currency)
            }
        }, { Transfer(it["number"] as Long, it["amount"] as Long, it["currency"].toString()) })
    }
    val current = codec(2)
    if (args.singleOrNull() == "--lifecycle") {
        runLifecycle(current)
        return@runBlocking
    }
    withTimeout(90000) {
        Messaging("transfers-v1").use { sdk ->
            val first = sdk.publish("transfers", codec(1), Outgoing("0", Transfer(0, 200, "NOK")))
            check(first.outcome == Outcome.PUBLISHED)
            val events = flow {
                for (i in 1L..130L) emit(Outgoing(i.toString(), Transfer(i, 200, "EUR"),
                    "account".encodeToByteArray(), listOf(Attribute("trace", i.toString().encodeToByteArray()))))
                emit(Outgoing<Transfer>("delete", null, "account".encodeToByteArray()))
                emit(Outgoing<Transfer>("", null))
            }
            val receipts = sdk.publishAll("transfers", current, events).toList()
            check(receipts.count { it.outcome == Outcome.PUBLISHED } == 131)
            check(receipts.last().outcome == Outcome.REJECTED)
            val seen = ConcurrentHashMap.newKeySet<Pair<String, String>>()
            val stop = CompletableDeferred<Unit>()
            var retry = true
            sdk.subscribe("ledger", current, concurrency = 1, drain = stop) { event ->
                check(event.id == "0" && event.value?.currency == "NOK")
                if (retry) { retry = false; throw RetryEvent() }
                seen.add(event.source to event.id)
                stop.complete(Unit)
            }
            // Reopen after a clean drain. In production, store identity and effect atomically.
            val done = CompletableDeferred<Unit>()
            sdk.subscribeBatch("ledger", current, concurrency = 1, drain = done) { batch ->
                batch.map { event ->
                    check(event.id != "0")
                    if (event.id == "delete") check(event.value == null)
                    else {
                        check(event.value == Transfer(event.id.toLong(), 200, "EUR"))
                        check(event.headers.single().value?.decodeToString() == event.id)
                    }
                    if (seen.add(event.source to event.id) && seen.size == 132) done.complete(Unit)
                    Decision.SUCCESS
                }
            }
            check(seen.size == 132)
            println("M4_KOTLIN_OK unique=132 rejected=1 retry=1")
        }
    }
}
