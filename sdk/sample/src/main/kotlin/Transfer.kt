import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import org.apache.avro.generic.GenericData
import pillion.*
import java.io.File
import java.util.concurrent.ConcurrentHashMap

data class Transfer(val number: Long, val amount: Long, val currency: String)

fun main(args: Array<String>) = runBlocking {
    // Only the fixture files have an editor-added line ending. Production
    // artifacts should contain the registry strings verbatim.
    val schemas = (2 downTo 1).associate {
        "transfer/$it" to File("fixtures/transfer-v$it.avsc").readText().trimEnd('\r', '\n')
    }
    fun codec(v: Int, json: Map<String, String> = schemas, failRead: Boolean = false): AvroCodec<Transfer> {
        val ref = "transfer/$v"
        return AvroCodec.fromSchemaJson(ref, json, { transfer, schema ->
            GenericData.Record(schema).apply {
                put("number", transfer.number)
                put("amount", transfer.amount)
                if (v == 2) put("currency", transfer.currency)
            }
        }, {
            if (failRead) error("reader failed")
            Transfer(it["number"] as Long, it["amount"] as Long, it["currency"].toString())
        })
    }
    val current = codec(2)
    if (args.firstOrNull() == "--compat") {
        runCompatibility(args[1], schemas, current)
        return@runBlocking
    }
    if (args.singleOrNull() == "--lifecycle") {
        runLifecycle(current, codec(2, failRead = true))
        return@runBlocking
    }
    withTimeout(90000) {
        Messaging("transfers-v1").use { sdk ->
            // Change just the older writer. A name check or a check of only
            // the current writer would miss this mismatch.
            val wrong = codec(2, schemas + ("transfer/1" to schemas.getValue("transfer/1").replace("amount", "total")))
            suspend fun expectFailure(reason: String, action: suspend () -> Unit) {
                val failure = withTimeout(5000) { runCatching { action() }.exceptionOrNull() }
                check(failure?.message?.contains(reason) == true) { "Expected $reason, got $failure" }
            }
            expectFailure("catalog mismatch") {
                sdk.publish("transfers", wrong, Outgoing("unaccepted", Transfer(0, 200, "NOK")))
            }
            expectFailure("catalog mismatch") {
                sdk.subscribe("ledger", wrong) { error("Mismatched schema reached a handler") }
            }
            check(sdk.subscriptionStates.value["ledger"] == SubscriptionState.FAILED)
            expectFailure("requires partition ordering") {
                sdk.subscribeBatch("analytics", current, requirePartitionOrder = true) {
                    error("Unordered binding reached a handler")
                }
            }
            check(sdk.subscriptionStates.value["analytics"] == SubscriptionState.FAILED)
            println("ADMISSION_OK schema_rejections=2 ordering_rejections=1")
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
            sdk.subscribe("ledger", current, requirePartitionOrder = true, concurrency = 1, drain = stop) { event ->
                check(event.id == "0" && event.value?.currency == "NOK")
                if (retry) { retry = false; throw RetryEvent() }
                seen.add(event.source to event.id)
                stop.complete(Unit)
            }
            // Reopen after a clean drain. In production, store identity and effect atomically.
            val done = CompletableDeferred<Unit>()
            sdk.subscribeBatch("ledger", current, requirePartitionOrder = true, concurrency = 1, drain = done) { batch ->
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
