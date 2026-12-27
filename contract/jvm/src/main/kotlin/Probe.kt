package contract

import com.fasterxml.jackson.databind.ObjectMapper
import com.google.protobuf.ByteString
import io.grpc.ManagedChannelBuilder
import io.grpc.Status
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.*
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.avro.Schema
import org.apache.avro.generic.GenericData
import org.apache.avro.generic.GenericDatumReader
import org.apache.avro.generic.GenericDatumWriter
import org.apache.avro.generic.GenericRecord
import org.apache.avro.io.DecoderFactory
import org.apache.avro.io.EncoderFactory
import sidecar.v1.*
import java.io.ByteArrayOutputStream
import java.io.File
import java.nio.ByteBuffer
import java.util.HexFormat

private val binding = Open.newBuilder().setName("transfers").setMinor(7).setCatalog("transfers-v1").build()
private val catalog = ObjectMapper().readTree(File("fixtures/catalog.json")).get("writers")
private val schemas = catalog.associate { row ->
    row["ref"].asText() to Schema.Parser().parse(File("fixtures", row["schema"].asText()))
}

private fun event(id: String, ref: String): Event {
    val schema = schemas.getValue(ref)
    val record = GenericData.Record(schema)
    record.put("number", 7L)
    record.put("amount", 200L)
    if (ref == "transfer/2") record.put("currency", "EUR")
    val out = ByteArrayOutputStream()
    val encoder = EncoderFactory.get().binaryEncoder(out, null)
    GenericDatumWriter<GenericRecord>(schema).write(record, encoder)
    encoder.flush()
    val row = catalog.first { it["ref"].asText() == ref }
    val prefix = ByteBuffer.allocate(5).put(0.toByte()).putInt(row["registryId"].asInt()).array()
    check(HexFormat.of().formatHex(prefix + out.toByteArray()) == row["framedHex"].asText())
    return Event.newBuilder().setId(id).setWriter(ref).setPayload(ByteString.copyFrom(out.toByteArray()))
        .setKey(ByteString.EMPTY)
        .addHeaders(Header.newBuilder().setName("tag"))
        .addHeaders(Header.newBuilder().setName("tag").setValue(ByteString.EMPTY))
        .build()
}

private fun batch(vararg events: Event): PublishRequest {
    val records = PublishBatch.newBuilder()
    events.forEachIndexed { i, e -> records.addRecords(Submission.newBuilder().setAttempt(i + 1L).setEvent(e)) }
    return PublishRequest.newBuilder().setBatch(records).build()
}

private fun capacity(n: Int, bytes: Long = 4096) =
    Window.newBuilder().setRecords(n).setBytesLimit(bytes).build()

private fun subscribe(window: Window) = SubscribeRequest.newBuilder()
    .setOpen(Subscription.newBuilder().setBinding(binding).setCapacity(window)).build()

private fun result(token: ByteString, outcome: Processing): SubscribeRequest {
    val record = ProcessingResult.newBuilder().setToken(token).setOutcome(outcome)
    return SubscribeRequest.newBuilder().setResults(Results.newBuilder().addRecords(record)).build()
}

private suspend fun expect(code: Status.Code, test: suspend () -> Unit) {
    val failure = runCatching { test() }.exceptionOrNull() ?: error("expected $code")
    check(Status.fromThrowable(failure).code == code) { "expected $code, got $failure" }
}

private suspend fun exchange(client: EventServiceGrpcKt.EventServiceCoroutineStub) {
    val valid = event("a", "transfer/1")
    val newer = event("b", "transfer/2")
    val tombstone = Event.newBuilder().setId("c").setKey(ByteString.copyFromUtf8("7")).build()
    val request = batch(valid, valid.toBuilder().setWriter("missing").build(),
        valid.toBuilder().setId("simulate-unknown").build(), newer, tombstone)
    val tx = Channel<PublishRequest>(4)
    tx.send(PublishRequest.newBuilder().setOpen(binding).build())
    val receipts = mutableMapOf<Long, Publication>()
    var drained = false
    client.publish(tx.receiveAsFlow()).collect { response ->
        when {
            response.hasOpened() -> {
                check(response.opened.minor == 0 && response.opened.session.size() == 16)
                check(response.opened.limits.maxBatchRecords >= 5)
                tx.send(request)
                tx.send(PublishRequest.newBuilder().setDrain(Drain.getDefaultInstance()).build())
            }
            response.hasReceipts() -> response.receipts.recordsList.forEach {
                check(receipts.put(it.attempt, it.outcome) == null)
            }
            response.hasDrained() -> { drained = true; tx.close() }
            else -> error("unexpected publisher response")
        }
    }
    check(drained && receipts == mapOf(
        1L to Publication.PUBLICATION_PUBLISHED, 2L to Publication.PUBLICATION_REJECTED,
        3L to Publication.PUBLICATION_UNKNOWN, 4L to Publication.PUBLICATION_PUBLISHED,
        5L to Publication.PUBLICATION_PUBLISHED))
    println("PASS partial publication and explicit uncertainty")

    val rx = Channel<SubscribeRequest>(12)
    rx.send(subscribe(capacity(0)))
    val ids = mutableListOf<String>()
    val tokens = mutableSetOf<ByteString>()
    drained = false
    client.subscribe(rx.receiveAsFlow()).collect { response ->
        when {
            response.hasOpened() -> {
                check(response.opened.ordering == Ordering.ORDERING_NONE)
                rx.send(SubscribeRequest.newBuilder().setCapacity(capacity(1)).build())
            }
            response.hasBatch() -> {
                val delivery = response.batch.recordsList.single()
                val e = delivery.event
                check(tokens.add(delivery.token) && !delivery.token.isEmpty)
                check(e.source == "urn:bench")
                if (e.id == "c") {
                    check(!e.hasPayload() && e.key.toStringUtf8() == "7")
                } else {
                    check(e.hasKey() && e.key.isEmpty && e.hasPayload())
                    check(e.headersCount == 2 && !e.getHeaders(0).hasValue() && e.getHeaders(1).hasValue())
                    val decoder = DecoderFactory.get().binaryDecoder(e.payload.toByteArray(), null)
                    val decoded = GenericDatumReader<GenericRecord>(schemas.getValue(e.writer),
                        schemas.getValue("transfer/2")).read(null, decoder)
                    check(decoded["currency"].toString() == if (e.id == "a") "NOK" else "EUR")
                    check(decoded["amount"] == 200L && decoder.isEnd)
                }
                ids.add(e.id)
                val action = if (ids.size == 1) Processing.PROCESSING_RETRY else Processing.PROCESSING_SUCCESS
                val ack = result(delivery.token, action)
                if (ids.size == 4) rx.send(SubscribeRequest.newBuilder().setDrain(Drain.getDefaultInstance()).build())
                rx.send(ack)
                if (ids.size == 1) rx.send(ack)
            }
            response.hasDrained() -> { drained = true; rx.close() }
            else -> error("unexpected subscriber response")
        }
    }
    check(drained && ids == listOf("a", "b", "c", "a"))
    println("PASS Avro evolution, nulls, retry identity, duplicate result, drain")

    expect(Status.Code.INVALID_ARGUMENT) { client.publish(flowOf(request)).toList() }
    expect(Status.Code.FAILED_PRECONDITION) {
        client.publish(flowOf(PublishRequest.newBuilder().setOpen(binding.toBuilder().setCatalog("bad")).build())).toList()
    }
    expect(Status.Code.RESOURCE_EXHAUSTED) { client.subscribe(flowOf(subscribe(capacity(1, 1)))).toList() }
    expect(Status.Code.INVALID_ARGUMENT) {
        val bad = ProcessingResult.newBuilder().setToken(tokens.first()).setOutcomeValue(999)
        client.subscribe(flowOf(subscribe(capacity(0)),
            SubscribeRequest.newBuilder().setResults(Results.newBuilder().addRecords(bad)).build())).toList()
    }
    println("PASS invalid opening, unknown catalog, impossible window and unsupported outcome")
}

fun main() = runBlocking {
    val channel = ManagedChannelBuilder.forAddress("127.0.0.1", 7000).usePlaintext().build()
    try {
        withTimeout(30_000L) {
            exchange(EventServiceGrpcKt.EventServiceCoroutineStub(channel).withWaitForReady())
        }
        println("M2_INTEROP_OK")
    } finally {
        channel.shutdownNow()
    }
}
