import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.flow.asFlow
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.withTimeout
import org.apache.avro.generic.GenericData
import pillion.*

private data class LegacyTransfer(val number: Long, val amount: Long)

private fun legacy(schemas: Map<String, String>): AvroCodec<LegacyTransfer> =
    AvroCodec.fromSchemaJson("transfer/1", schemas, { value, schema ->
        GenericData.Record(schema).apply {
            put("number", value.number)
            put("amount", value.amount)
        }
    }, { row ->
        check(row.schema.getField("currency") == null)
        LegacyTransfer(row["number"] as Long, row["amount"] as Long)
    })

private fun key(i: Int): ByteArray? = when (i) {
    0 -> null
    1 -> byteArrayOf()
    2 -> byteArrayOf(0, -1, -128)
    3 -> "blåbær".encodeToByteArray()
    else -> "account-${i % 31}".encodeToByteArray()
}

private val tags = listOf(Attribute("tag", null), Attribute("tag", byteArrayOf()), Attribute("tag", byteArrayOf(0, -1)))

private suspend fun <T : Any> Messaging.readRetained(
    codec: Codec<T>, source: String, versions: Set<Int>, expected: (Int, Long) -> T
) {
    val ids = versions.flatMap { version -> (0..63).map { "v$version-$it" } }.toMutableSet()
    if (2 in versions) ids.add("delete")
    val stop = CompletableDeferred<Unit>()
    subscribe("ledger", codec, requirePartitionOrder = true, concurrency = 1, drain = stop) { event ->
        check(event.source == source && ids.remove(event.id)) { "Unexpected or duplicate delivery ${event.id}" }
        check(event.headers.size == tags.size)
        tags.zip(event.headers).forEach { (want, got) ->
            check(want.name == got.name && want.value.contentEquals(got.value))
        }
        if (event.id == "delete") {
            check(event.writer == null && event.value == null && key(1).contentEquals(event.key))
        } else {
            val version = event.id[1].digitToInt()
            val i = event.id.substringAfter('-').toInt()
            check(event.writer == "transfer/$version" && key(i).contentEquals(event.key))
            check(event.value == expected(version, i.toLong()))
        }
        if (ids.isEmpty()) stop.complete(Unit)
    }
    check(ids.isEmpty())
}

private suspend fun <T : Any> Messaging.sendFixtures(codec: Codec<T>, records: List<Outgoing<T>>) {
    val results = publishAll("transfers", codec, records.asFlow()).toList()
    check(results.map { it.id } == records.map { it.id } && results.all { it.outcome == Outcome.PUBLISHED })
}

// One real group across separate JVM and sidecar processes. The SDK never
// receives Kafka credentials, broker addresses, group names or offsets.
suspend fun runCompatibility(phase: String, schemas: Map<String, String>, current: AvroCodec<Transfer>) =
    withTimeout(90000) {
        Messaging("transfers-v1").use { client ->
            val previous = legacy(schemas)
            fun upgraded(version: Int, number: Long) =
                Transfer(number, 1000 + number, if (version == 1) "NOK" else "EUR")
            when (phase) {
                "upgrade" -> client.readRetained(current, "urn:fixture:jvm", setOf(1), ::upgraded)
                "missing-pin", "old-pair" -> {
                    val stale = legacy(schemas.filterKeys { it == "transfer/1" })
                    val reason = if (phase == "missing-pin") "catalog mismatch" else "unrecognized record or writer"
                    val failure = runCatching {
                        client.subscribe("ledger", stale, requirePartitionOrder = true) {
                            error("Unsupported rollback reached a handler")
                        }
                    }.exceptionOrNull()
                    check(failure?.message?.contains(reason) == true) { "Expected $reason, got $failure" }
                    check(client.subscriptionStates.value["ledger"] == SubscriptionState.FAILED)
                }
                "rollback" -> client.readRetained(previous, "urn:fixture:jvm", setOf(2)) { _, n ->
                    LegacyTransfer(n, 1000 + n)
                }
                "resume" -> {
                    client.sendFixtures(previous, List(64) { i ->
                        Outgoing("v1-$i", LegacyTransfer(i.toLong(), 1000L + i), key(i), tags)
                    })
                    client.sendFixtures(current, List(64) { i ->
                        Outgoing("v2-$i", upgraded(2, i.toLong()), key(i), tags)
                    } + Outgoing<Transfer>("delete", null, key(1), tags))
                    client.readRetained(current, "urn:fixture:sdk", setOf(1, 2), ::upgraded)
                }
                else -> error("Unknown sample phase")
            }
            println("COMPAT_PHASE_OK $phase")
        }
    }
