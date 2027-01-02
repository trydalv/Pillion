package pillion

import com.google.protobuf.ByteString
import io.grpc.Metadata
import io.grpc.Status
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import sidecar.v1.*
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import kotlin.test.*

private object Text : Codec<String> {
    override val writer = "text"
    override fun encode(value: String) = value.encodeToByteArray()
    override fun decode(writer: String, bytes: ByteArray) = bytes.decodeToString()
}

private val session = Opened.newBuilder().setSession(ByteString.copyFromUtf8("test"))
    .setLimits(Limits.newBuilder().setMaxBatchRecords(64).setMaxFrameBytes(4096).setMaxEventBytes(1024)
        .setCeiling(Window.newBuilder().setRecords(64).setBytesLimit(4096))).build()

private class Faults : EventServiceGrpcKt.EventServiceCoroutineImplBase() {
    val attempts = AtomicInteger()
    val subscriptions = AtomicInteger()
    val successes = AtomicInteger()

    override fun publish(requests: Flow<PublishRequest>): Flow<PublishResponse> = flow {
        var name = ""
        requests.collect { frame ->
            if (frame.hasOpen()) {
                name = frame.open.name
                emit(PublishResponse.newBuilder().setOpened(session).build())
            }
            if (frame.hasBatch()) {
                attempts.addAndGet(frame.batch.recordsCount)
                if (name != "out") {
                    val receipt = sidecar.v1.Receipt.newBuilder()
                        .setAttempt(frame.batch.getRecords(0).attempt)
                        .setOutcome(Publication.PUBLICATION_PUBLISHED)
                    val records = Receipts.newBuilder().addRecords(receipt)
                    emit(PublishResponse.newBuilder().setReceipts(records).build())
                }
                if (name != "drain-failure") throw Status.UNAVAILABLE.asException()
            }
            if (frame.hasDrain()) throw Status.UNAVAILABLE.asException()
        }
    }

    override fun subscribe(requests: Flow<SubscribeRequest>): Flow<SubscribeResponse> = flow {
        val n = subscriptions.incrementAndGet()
        requests.takeWhile { frame ->
            if (frame.hasOpen()) {
                if (n == 1) throw Status.UNAVAILABLE.asException()
                val opened = Subscribed.newBuilder().setStream(session).setOrdering(Ordering.ORDERING_NONE)
                emit(SubscribeResponse.newBuilder().setOpened(opened).build())
                val e = Event.newBuilder().setId("one").setSource("test")
                val d = Delivery.newBuilder().setEvent(e).setToken(ByteString.copyFromUtf8("token"))
                emit(SubscribeResponse.newBuilder().setBatch(Deliveries.newBuilder().addRecords(d)).build())
            }
            if (frame.hasResults()) {
                successes.incrementAndGet()
                emit(SubscribeResponse.newBuilder().setDrained(Drained.getDefaultInstance()).build())
                false
            } else true
        }.collect()
    }
}

private class LifecyclePeer : EventServiceGrpcKt.EventServiceCoroutineImplBase() {
    val opens = AtomicInteger()
    val drains = AtomicInteger()
    val pausedOpens = AtomicInteger()
    val grants = AtomicInteger()
    val finishDrain = CompletableDeferred<Unit>()

    override fun subscribe(requests: Flow<SubscribeRequest>): Flow<SubscribeResponse> = flow {
        val drained = SubscribeResponse.newBuilder().setDrained(Drained.getDefaultInstance()).build()
        var name = ""
        requests.takeWhile { frame ->
            if (frame.hasOpen()) {
                val n = opens.incrementAndGet()
                name = frame.open.binding.name
                when (name) {
                    "busy" -> throw Status.ALREADY_EXISTS.asException()
                    "offline" -> throw Status.UNAVAILABLE.asException()
                    "denied" -> throw Status.PERMISSION_DENIED.asException()
                    "broken" -> throw Status.UNKNOWN.withDescription("channel closed").asException()
                }
                if (frame.open.hasCapacity() && frame.open.capacity.records == 0 && frame.open.capacity.bytesLimit == 0L) {
                    pausedOpens.incrementAndGet()
                }
                val mode = when {
                    name == "changed" && n == 1 || name == "partition" -> Ordering.ORDERING_PARTITION
                    name == "key" -> Ordering.ORDERING_KEY
                    else -> Ordering.ORDERING_NONE
                }
                val opened = Subscribed.newBuilder().setStream(session).setOrdering(mode)
                if (name == "future") opened.orderingValue = 99
                emit(SubscribeResponse.newBuilder().setOpened(opened).build())
                // The sidecar also drains before it ends a stream with an error.
                if (name == "blocked" || name == "expired" && n == 1) {
                    emit(SubscribeResponse.newBuilder().setDrain(Drain.getDefaultInstance()).build())
                    throw (if (name == "blocked") Status.FAILED_PRECONDITION else Status.DEADLINE_EXCEEDED).asException()
                }
                if (n == 1 && name == "restart") {
                    emit(SubscribeResponse.newBuilder().setDrain(Drain.getDefaultInstance()).build())
                    finishDrain.await()
                    emit(drained)
                    return@takeWhile false
                }
            }
            // The other two wait until the application stops.
            if (frame.hasCapacity() && name != "restart" && name != "expired") {
                if (frame.capacity.records > 0 && frame.capacity.bytesLimit > 0) grants.incrementAndGet()
                emit(SubscribeResponse.newBuilder().setDrain(Drain.getDefaultInstance()).build())
                emit(drained)
                return@takeWhile false
            }
            if (frame.hasDrain()) {
                drains.incrementAndGet()
                emit(drained)
                return@takeWhile false
            }
            true
        }.collect()
    }
}

private fun window(records: Int, bytes: Long) = Window.newBuilder().setRecords(records).setBytesLimit(bytes).build()

/** Sends as many events as the credit allows and records what comes back. */
private class PrefetchPeer(
    private val returnsUnstarted: Boolean, private val total: Int, private val retire: Deferred<Unit>? = null,
    private val ceiling: Window = window(8192, 16L shl 20),
    private val crossing: CompletableDeferred<Unit>? = null
) : EventServiceGrpcKt.EventServiceCoroutineImplBase() {
    val credits = CopyOnWriteArrayList<Int>()
    val frames = CopyOnWriteArrayList<List<ProcessingResult>>()
    val drained = AtomicBoolean()
    fun outcomes() = frames.flatten().associate { it.token.toStringUtf8().toInt() to it.outcome }

    override fun subscribe(requests: Flow<SubscribeRequest>): Flow<SubscribeResponse> = flow {
        var credit = 0
        var sent = 0
        var open = 0
        var pending: SubscribeResponse? = null
        suspend fun fill() {
            val batch = Deliveries.newBuilder()
            while (!drained.get() && open < credit && sent < total) {
                val event = Event.newBuilder().setId("$sent").setSource("test").setWriter("text").setPayload(ByteString.EMPTY)
                batch.addRecords(Delivery.newBuilder().setEvent(event).setToken(ByteString.copyFromUtf8("${sent++}")))
                open++
            }
            if (batch.recordsCount > 0) {
                val response = SubscribeResponse.newBuilder().setBatch(batch).build()
                if (crossing == null) emit(response) else {
                    // The delivery was admitted before the client's drain reached the peer.
                    pending = response
                    crossing.complete(Unit)
                }
            }
        }
        requests.takeWhile { frame ->
            if (frame.hasOpen()) {
                credit = frame.open.capacity.records
                credits += credit
                val opened = Subscribed.newBuilder().setStream(session).setOrdering(Ordering.ORDERING_NONE)
                    .setReturnsUnstarted(returnsUnstarted)
                opened.streamBuilder.limitsBuilder.ceiling = ceiling
                emit(SubscribeResponse.newBuilder().setOpened(opened).build())
                fill()
            }
            if (frame.hasCapacity()) {
                if (frame.capacity.records > ceiling.records || frame.capacity.bytesLimit > ceiling.bytesLimit) {
                    throw Status.INVALID_ARGUMENT.asException()
                }
                credit = frame.capacity.records
                credits += credit
                fill()
                if (retire != null) {
                    retire.await()
                    drained.set(true)
                    emit(SubscribeResponse.newBuilder().setDrain(Drain.getDefaultInstance()).build())
                }
            }
            if (frame.hasResults()) {
                val records = frame.results.recordsList
                if (records.any { it.outcome == Processing.PROCESSING_NOT_STARTED } && !drained.get()) {
                    throw Status.INVALID_ARGUMENT.asException()
                }
                frames += records
                open -= records.size
                fill()
            }
            if (frame.hasDrain()) {
                drained.set(true)
                pending?.let { emit(it) }
                pending = null
            }
            if (drained.get() && open == 0) {
                emit(SubscribeResponse.newBuilder().setDrained(Drained.getDefaultInstance()).build())
                false
            } else true
        }.collect()
    }
}

/** Follows the sidecar's rule: an event that fails three times or is rejected ends the stream. "skipped" goes to quarantine. */
internal class FailurePeer(private vararg val ids: String, private val expired: Deferred<Unit>? = null) : EventServiceGrpcKt.EventServiceCoroutineImplBase() {
    val reasons = CopyOnWriteArrayList<String>()

    private fun delivery(id: String, attempt: Int) = Delivery.newBuilder().setAttempt(attempt)
        .setToken(ByteString.copyFromUtf8("$id/$attempt"))
        .setEvent(Event.newBuilder().setId(id).setSource("test").setWriter("text").setPayload(ByteString.EMPTY)).build()

    private fun ended(token: ByteString, what: String) = Status.ABORTED
        .withDescription("the event at partition 3 offset 17 $what")
        .asException(Metadata().apply {
            put(Metadata.Key.of("sidecar-token-bin", Metadata.BINARY_BYTE_MARSHALLER), token.toByteArray())
        })

    override fun subscribe(requests: Flow<SubscribeRequest>): Flow<SubscribeResponse> = flow {
        val open = mutableMapOf<ByteString, Delivery>()
        var draining = false
        suspend fun deliver(records: List<Delivery>) {
            if (records.isEmpty()) return
            records.associateByTo(open) { it.token }
            emit(SubscribeResponse.newBuilder().setBatch(Deliveries.newBuilder().addAllRecords(records)).build())
        }
        requests.takeWhile { frame ->
            if (frame.hasOpen()) {
                val opened = Subscribed.newBuilder().setStream(session).setOrdering(Ordering.ORDERING_NONE)
                    .setReturnsUnstarted(true).setMaxAttempts(3)
                emit(SubscribeResponse.newBuilder().setOpened(opened).build())
                deliver(ids.map { delivery(it, 1) })
                expired?.let {
                    it.await()
                    emit(SubscribeResponse.newBuilder().setDrain(Drain.getDefaultInstance()).build())
                    throw ended(open.keys.first(), "was not finished within 10 seconds, 3 times")
                }
            }
            if (frame.hasResults()) {
                deliver(frame.results.recordsList.mapNotNull { result ->
                    val sent = checkNotNull(open.remove(result.token))
                    if (result.outcome == Processing.PROCESSING_SUCCESS) return@mapNotNull null
                    reasons += result.reason
                    if (result.outcome == Processing.PROCESSING_REJECT) {
                        if (sent.event.id == "skipped") return@mapNotNull null
                        throw ended(result.token, "was rejected")
                    }
                    if (sent.attempt == 3) throw ended(result.token, "failed 3 times")
                    delivery(sent.event.id, sent.attempt + 1)
                })
            }
            if (frame.hasDrain()) draining = true
            if (draining && open.isEmpty()) {
                emit(SubscribeResponse.newBuilder().setDrained(Drained.getDefaultInstance()).build())
                false
            } else true
        }.collect()
    }
}

private suspend fun withClient(
    peer: EventServiceGrpcKt.EventServiceCoroutineImplBase,
    test: suspend CoroutineScope.(Messaging) -> Unit
) {
    val server = io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
        .forAddress(java.net.InetSocketAddress("127.0.0.1", 0)).addService(peer).build().start()
    try {
        withTimeout(15000) { Messaging("test", server.port).use { test(it) } }
    } finally { server.shutdownNow() }
}

/** Accepts every stream and confirms every event, until it goes away. */
private class HealthyPeer(private val gone: Deferred<Unit>) : EventServiceGrpcKt.EventServiceCoroutineImplBase() {
    override fun publish(requests: Flow<PublishRequest>): Flow<PublishResponse> = flow {
        requests.collect { frame ->
            val reply = PublishResponse.newBuilder()
            if (frame.hasOpen()) reply.setOpened(session)
            if (frame.hasBatch()) reply.setReceipts(Receipts.newBuilder().addAllRecords(frame.batch.recordsList.map {
                sidecar.v1.Receipt.newBuilder().setAttempt(it.attempt).setOutcome(Publication.PUBLICATION_PUBLISHED).build()
            }))
            if (frame.hasDrain()) reply.setDrained(Drained.getDefaultInstance())
            emit(reply.build())
        }
    }

    override fun subscribe(requests: Flow<SubscribeRequest>): Flow<SubscribeResponse> = flow {
        requests.first { it.hasOpen() }
        emit(SubscribeResponse.newBuilder()
            .setOpened(Subscribed.newBuilder().setStream(session).setOrdering(Ordering.ORDERING_NONE)).build())
        gone.await()
        throw Status.UNAVAILABLE.asException()
    }
}

private fun serve(port: Int, gone: Deferred<Unit>) = io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
    .forAddress(java.net.InetSocketAddress("127.0.0.1", port)).addService(HealthyPeer(gone)).build().start()

class MessagingTest {
    // gRPC alone tries about 9 and 16 seconds after the loss, so the peer comes back between the two.
    @Test fun reconnectsSoonAfterALongInterruption() = runBlocking {
        val gone = CompletableDeferred<Unit>()
        val first = serve(0, gone)
        val port = first.port
        var server = first
        try {
            Messaging("test", port).use { publisher ->
                Messaging("test", port).use { subscriber ->
                    withTimeout(45_000) {
                        assertEquals(Outcome.PUBLISHED, publisher.publish("out", Text, Outgoing("before", "x")).outcome)
                        val job = launch { subscriber.subscribe("in", Text) { } }
                        subscriber.subscriptionStates.first { it["in"] == SubscriptionState.OPEN }
                        first.shutdown()
                        gone.complete(Unit)
                        first.awaitTermination()
                        // Nobody waits for an absent sidecar, and only a call makes an idle client notice it.
                        assertEquals(Status.Code.UNAVAILABLE, Status.fromThrowable(assertFails {
                            publisher.publish("out", Text, Outgoing("during", "x"))
                        }).code)
                        delay(11_000)
                        server = serve(port, CompletableDeferred())
                        val back = System.nanoTime()
                        fun waited() = (System.nanoTime() - back) / 1_000_000
                        val open = async {
                            subscriber.subscriptionStates.first { it["in"] == SubscriptionState.OPEN }
                            waited()
                        }
                        // The first call already works. It is not needed to start the connection.
                        delay(2000)
                        assertEquals(Outcome.PUBLISHED, publisher.publish("out", Text, Outgoing("after", "x")).outcome)
                        val millis = open.await()
                        assertTrue(millis < 6500, "the subscription took $millis ms")
                        job.cancelAndJoin()
                    }
                }
            }
        } finally { server.shutdownNow() }
    }

    @Test fun requiredOrderIsRecheckedBeforeCreditOnEveryOpen() = runBlocking {
        val peer = LifecyclePeer()
        withClient(peer) { sdk ->
            val failure = assertFailsWith<IllegalStateException> {
                sdk.subscribe("changed", Text, requirePartitionOrder = true) { fail("unexpected delivery") }
            }
            assertEquals("Subscription changed requires partition ordering, but the sidecar uses none. " +
                "Change Ordering in the sidecar configuration or the required order.", failure.message)
            assertEquals(2, peer.opens.get())
            assertEquals(2, peer.pausedOpens.get())
            assertEquals(1, peer.grants.get())
            assertEquals(SubscriptionState.FAILED, sdk.subscriptionStates.value["changed"])
        }
    }

    @Test fun unknownOrderFailsBeforeDelivery() = runBlocking {
        withClient(LifecyclePeer()) { sdk ->
            val failure = runCatching { sdk.subscribe("future", Text) { fail("unexpected delivery") } }.exceptionOrNull()
            assertTrue(failure is IllegalStateException && "does not support" in failure.message!!)
            assertEquals(SubscriptionState.FAILED, sdk.subscriptionStates.value["future"])
        }
    }

    @Test fun requiredOrderAcceptsOnlyThatOrderOrStricter() = runBlocking {
        suspend fun open(offered: String, required: EventOrder, batch: Boolean): Boolean {
            val peer = LifecyclePeer()
            var accepted = false
            withClient(peer) { sdk ->
                val failure = runCatching {
                    coroutineScope {
                        val job = launch {
                            if (batch) sdk.subscribeBatch(offered, Text, required) { fail("unexpected delivery") }
                            else sdk.subscribe(offered, Text, required) { fail("unexpected delivery") }
                        }
                        while (peer.grants.get() == 0) delay(1)
                        job.cancelAndJoin()
                    }
                }.exceptionOrNull()
                accepted = peer.grants.get() > 0
                assertTrue(peer.pausedOpens.get() > 0)
                if (!accepted) assertTrue(failure is IllegalStateException && "requires" in failure.message!!)
            }
            return accepted
        }
        for (batch in listOf(false, true)) {
            assertTrue(open("key", EventOrder.KEY, batch))
            assertTrue(open("partition", EventOrder.KEY, batch))
            assertFalse(open("none", EventOrder.KEY, batch))
            assertTrue(open("partition", EventOrder.PARTITION, batch))
            assertFalse(open("key", EventOrder.PARTITION, batch))
            assertFalse(open("none", EventOrder.PARTITION, batch))
        }
    }

    @Test fun peerDrainReopensUnlessApplicationStops() = runBlocking {
        for (stopDuringDrain in listOf(false, true)) {
            val peer = LifecyclePeer()
            withClient(peer) { sdk ->
                val stop = CompletableDeferred<Unit>()
                val job = launch { sdk.subscribe("restart", Text, drain = stop) { fail("unexpected event") } }
                sdk.subscriptionStates.first { it["restart"] == SubscriptionState.DRAINING }
                if (stopDuringDrain) stop.complete(Unit)
                peer.finishDrain.complete(Unit)
                if (!stopDuringDrain) {
                    sdk.subscriptionStates.first { it["restart"] == SubscriptionState.OPEN }
                    assertFailsWith<IllegalStateException> { sdk.subscribe("restart", Text) { } }
                    assertEquals(SubscriptionState.OPEN, sdk.subscriptionStates.value["restart"])
                    stop.complete(Unit)
                }
                job.join()
                assertEquals(SubscriptionState.STOPPED, sdk.subscriptionStates.value["restart"])
                assertEquals(if (stopDuringDrain) 1 else 2, peer.opens.get())
                assertEquals(if (stopDuringDrain) 0 else 1, peer.drains.get())
            }
        }
    }

    @Test fun terminalFailuresAreVisibleAndNeverRetried() = runBlocking {
        val peer = LifecyclePeer()
        withClient(peer) { sdk ->
            for ((name, code) in mapOf("busy" to Status.Code.ALREADY_EXISTS, "denied" to Status.Code.PERMISSION_DENIED,
                "broken" to Status.Code.UNKNOWN)) {
                val err = assertFails { sdk.subscribe(name, Text) { } }
                assertEquals(code, Status.fromThrowable(err).code)
                assertEquals(SubscriptionState.FAILED, sdk.subscriptionStates.value[name])
            }
            assertEquals(3, peer.opens.get())
        }
    }

    // A sidecar that is killed while the SDK opens its subscription again. The race is too rare to provoke here.
    @Test fun closingConnectionIsNotAFinalError() {
        assertTrue(connectionLost(Status.UNKNOWN.withCause(java.nio.channels.ClosedChannelException())))
        assertTrue(connectionLost(Status.UNAVAILABLE))
        assertFalse(connectionLost(Status.UNKNOWN))
        assertFalse(connectionLost(Status.UNKNOWN.withCause(IllegalStateException())))
    }

    @Test fun backoffIsInterruptible() = runBlocking {
        for (stopLocally in listOf(false, true)) {
            val peer = LifecyclePeer()
            withClient(peer) { sdk ->
                val stop = CompletableDeferred<Unit>()
                val job = launch { sdk.subscribe("offline", Text, drain = stop) { } }
                sdk.subscriptionStates.first { it["offline"] == SubscriptionState.RECONNECTING }
                if (stopLocally) stop.complete(Unit) else job.cancel()
                job.join()
                assertEquals(SubscriptionState.STOPPED, sdk.subscriptionStates.value["offline"])
                assertEquals(1, peer.opens.get())
            }
        }
    }

    @Test fun olderSidecarEndsOnTheFirstException() = runBlocking {
        val peer = Faults() // announces no attempts
        withClient(peer) { sdk ->
            val err = assertFails { sdk.subscribe("in", Text) { throw Status.UNAVAILABLE.asRuntimeException() } }
            assertEquals(Status.Code.UNAVAILABLE, Status.fromThrowable(err).code)
            assertEquals(SubscriptionState.FAILED, sdk.subscriptionStates.value["in"])
            assertEquals(2, peer.subscriptions.get()) // First RPC failed, second reached the handler.
            assertEquals(0, peer.successes.get())
        }
    }

    @Test fun exceptionIsRetriedAndThenReported() = runBlocking {
        val peer = FailurePeer("good", "skipped", "bad", "worse")
        withClient(peer) { sdk ->
            val attempts = CopyOnWriteArrayList<Pair<String, Int>>()
            // Several events fail. The error belongs to the one that the sidecar names. A status
            // from the handler's own call must not look like a lost sidecar.
            val failure = assertFailsWith<HandlerFailed> {
                sdk.subscribe("orders", Text) {
                    attempts += it.id to it.attempt
                    if (it.id == "skipped") throw RejectEvent()
                    if (it.id != "good") throw Status.UNAVAILABLE.withDescription("${it.id} ${it.attempt}").asRuntimeException()
                }
            }
            assertEquals("Subscription orders stopped: the event at partition 3 offset 17 failed 3 times", failure.message)
            assertEquals("UNAVAILABLE: ${failure.eventId} 3", failure.cause?.message)
            assertEquals(listOf(1, 2, 3), attempts.filter { it.first == failure.eventId }.map { it.second })
            assertEquals(1, attempts.count { it.first == "good" })
            assertEquals(Status.Code.ABORTED, Status.fromThrowable(failure.suppressed.single()).code)
            assertEquals(setOf("RejectEvent", "StatusRuntimeException"), peer.reasons.toSet())
            assertEquals(SubscriptionState.FAILED, sdk.subscriptionStates.value["orders"])
        }
    }

    @Test fun rejectionKeepsItsReason() = runBlocking {
        val peer = FailurePeer("bad")
        withClient(peer) { sdk ->
            val failure = assertFailsWith<HandlerFailed> {
                sdk.subscribe("orders", Text) { throw RejectEvent("no such order", NoSuchElementException("17")) }
            }
            assertEquals("Subscription orders stopped: the event at partition 3 offset 17 was rejected", failure.message)
            assertTrue(failure.cause is RejectEvent && failure.cause?.message == "no such order")
            assertEquals(listOf("NoSuchElementException"), peer.reasons.toList())
        }
    }

    @Test fun timeoutInsideTheHandlerIsAFailedAttempt() = runBlocking {
        val peer = FailurePeer("slow")
        withClient(peer) { sdk ->
            val stop = CompletableDeferred<Unit>()
            sdk.subscribe("orders", Text, drain = stop) {
                if (it.attempt < 3) withTimeout(1) { awaitCancellation() }
                stop.complete(Unit)
            }
            assertEquals(List(2) { "TimeoutCancellationException" }, peer.reasons.toList())
            assertEquals(SubscriptionState.STOPPED, sdk.subscriptionStates.value["orders"])
        }
    }

    @Test fun eventThatTakesTooLongIsNamed() = runBlocking {
        for (batch in listOf(false, true)) {
            val started = CompletableDeferred<Unit>()
            withClient(FailurePeer("stuck", "waiting", expired = started)) { sdk ->
                val failure = assertFailsWith<HandlerFailed> {
                    suspend fun handle(id: String) {
                        if (id != "stuck") return
                        started.complete(Unit)
                        awaitCancellation()
                    }
                    if (batch) sdk.subscribeBatch("orders", Text) { events -> events.map { handle(it.id); Decision.SUCCESS } }
                    else sdk.subscribe("orders", Text, concurrency = 1) { handle(it.id) }
                }
                assertEquals("stuck", failure.eventId)
                assertEquals("Subscription orders stopped: the event at partition 3 offset 17 was not finished within 10 seconds, 3 times", failure.message)
                assertEquals(null, failure.cause)
                assertEquals(SubscriptionState.FAILED, sdk.subscriptionStates.value["orders"])
            }
        }
    }

    @Test fun nothingButTheHandlersExceptionsCountsAsAnAttempt() = runBlocking {
        val peer = FailurePeer("one")
        withClient(peer) { sdk ->
            assertFailsWith<NotImplementedError> { sdk.subscribe("orders", Text) { TODO("later") } }
            assertEquals(SubscriptionState.FAILED, sdk.subscriptionStates.value["orders"])
            val unreadable = object : Codec<String> by Text {
                override fun decode(writer: String, bytes: ByteArray) = throw IllegalArgumentException("unreadable")
            }
            val failure = assertFailsWith<IllegalArgumentException> { sdk.subscribe("orders", unreadable) { fail("unexpected event") } }
            assertEquals("unreadable", failure.message)
            assertFailsWith<IllegalArgumentException> { sdk.subscribeBatch("orders", unreadable) { fail("unexpected event") } }
            val canceled = assertFailsWith<CancellationException> { sdk.subscribe("orders", Text) { throw CancellationException("stop") } }
            assertEquals("stop", canceled.message)
            assertEquals(SubscriptionState.STOPPED, sdk.subscriptionStates.value["orders"])
            assertTrue(peer.reasons.isEmpty())
        }
    }

    @Test fun failedBatchIsRetriedAndThenReported() = runBlocking {
        val peer = FailurePeer("a", "b")
        withClient(peer) { sdk ->
            val attempts = CopyOnWriteArrayList<Pair<String, Int>>()
            val failure = assertFailsWith<HandlerFailed> {
                sdk.subscribeBatch("orders", Text) { batch ->
                    attempts += batch.map { it.id to it.attempt }
                    error("database down")
                }
            }
            assertEquals("database down", failure.cause?.message)
            for (id in listOf("a", "b")) assertEquals(listOf(1, 2, 3), attempts.filter { it.first == id }.map { it.second })
            assertEquals(setOf("IllegalStateException"), peer.reasons.toSet())
            // A returned decision has no exception.
            val decided = assertFailsWith<HandlerFailed> {
                sdk.subscribeBatch("orders", Text) { batch -> batch.map { if (it.id == "b") Decision.REJECT else Decision.SUCCESS } }
            }
            assertEquals("b", decided.eventId)
            assertNull(decided.cause)
            val short = assertFailsWith<IllegalStateException> { sdk.subscribeBatch("orders", Text) { emptyList() } }
            assertEquals("One decision required per event", short.message)
        }
    }

    @Test fun nullsAndUnknownEnums() {
        val e = Outgoing<String>("one", null, byteArrayOf(),
            listOf(Attribute("tag", null), Attribute("tag", byteArrayOf()))).wire(Text)
        assertFalse(e.hasPayload())
        assertTrue(e.hasKey())
        assertFalse(e.getHeaders(0).hasValue())
        assertTrue(e.getHeaders(1).hasValue())
        val r = sidecar.v1.Receipt.newBuilder().setOutcomeValue(933).setRetryable(true).build().publicReceipt("a")
        assertEquals(Outcome.UNKNOWN, r.outcome)
        assertFalse(r.retryable)
    }

    @Test fun disconnectAndCancellation() = runBlocking {
        val peer = Faults()
        val server = io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
            .forAddress(java.net.InetSocketAddress("127.0.0.1", 0)).addService(peer).build().start()
        try {
            withTimeout(15000) {
                Messaging("test", server.port).use { sdk ->
                    assertEquals(Outcome.UNKNOWN, sdk.publish("out", Text, Outgoing("a", "x")).outcome)
                    assertEquals(1, peer.attempts.get())
                    val confirmed = sdk.publish("drain-failure", Text, Outgoing("b", "y"))
                    assertEquals(Outcome.PUBLISHED, confirmed.outcome)
                    val partial = sdk.publishAll("partial", Text,
                        flowOf(Outgoing("c", "one"), Outgoing("d", "two")), lingerMillis = 1000).toList()
                    assertEquals(listOf(Outcome.PUBLISHED, Outcome.UNKNOWN), partial.map { it.outcome })
                    assertEquals(4, peer.attempts.get())
                    val started = CompletableDeferred<Unit>()
                    val job = launch {
                        sdk.subscribe("in", Text) { started.complete(Unit); awaitCancellation() }
                    }
                    started.await()
                    job.cancelAndJoin()
                    assertEquals(2, peer.subscriptions.get())
                    assertEquals(0, peer.successes.get())
                    val drain = CompletableDeferred<Unit>()
                    sdk.subscribe("in", Text, drain = drain) {
                        assertEquals("one", it.id)
                        drain.complete(Unit)
                    }
                    assertEquals(1, peer.successes.get())
                }
            }
        } finally { server.shutdownNow() }
    }

    @Test fun eventsWaitForAFreeHandler() = runBlocking {
        val peer = PrefetchPeer(returnsUnstarted = true, total = 200)
        withClient(peer) { client ->
            val stop = CompletableDeferred<Unit>()
            val running = AtomicInteger()
            val most = AtomicInteger()
            val handled = CopyOnWriteArrayList<Int>()
            client.subscribe("orders", Text, concurrency = 3, drain = stop) {
                most.accumulateAndGet(running.incrementAndGet(), ::maxOf)
                delay(1)
                running.decrementAndGet()
                handled += it.id.toInt()
                if (handled.size == 200) stop.complete(Unit)
            }
            assertEquals(listOf(0, 67), peer.credits.toList())
            assertEquals(3, most.get())
            assertEquals((0 until 200).toList(), handled.sorted())
            assertTrue(peer.outcomes().size == 200 && peer.outcomes().values.all { it == Processing.PROCESSING_SUCCESS })
        }
    }

    // A handler that blocks its thread, as most database drivers do.
    @Test fun handlersRunOnSeveralThreads() = runBlocking {
        val peer = PrefetchPeer(returnsUnstarted = true, total = 2000)
        withClient(peer) { client ->
            val stop = CompletableDeferred<Unit>()
            val threads = ConcurrentHashMap.newKeySet<Thread>()
            val running = AtomicInteger()
            val most = AtomicInteger()
            val together = CountDownLatch(8)
            val handled = ConcurrentHashMap<String, Int>()
            withContext(Dispatchers.IO) {
                client.subscribe("orders", Text, concurrency = 8, drain = stop) {
                    most.accumulateAndGet(running.incrementAndGet(), ::maxOf)
                    threads += Thread.currentThread()
                    together.countDown()
                    assertTrue(together.await(10, TimeUnit.SECONDS), "the handlers did not run at the same time")
                    if (it.id.toInt() % 50 == 0) Thread.sleep(1)
                    handled.merge(it.id, 1, Int::plus)
                    running.decrementAndGet()
                    if (handled.size == 2000) stop.complete(Unit)
                }
            }
            assertEquals(8, most.get())
            assertTrue(threads.size >= 8, "${threads.size} threads")
            assertEquals(2000, handled.size)
            assertTrue(handled.values.all { it == 1 })
            assertTrue(peer.outcomes().size == 2000 && peer.outcomes().values.all { it == Processing.PROCESSING_SUCCESS })
        }
    }

    @Test fun oneSlowEventDoesNotHoldUpOthers() = runBlocking {
        val peer = PrefetchPeer(returnsUnstarted = true, total = 200)
        withClient(peer) { client ->
            val stop = CompletableDeferred<Unit>()
            val others = AtomicInteger()
            client.subscribe("orders", Text, concurrency = 2, drain = stop) {
                // Needs more than one full window of other events to finish first.
                if (it.id == "0") { while (others.get() < 199) delay(1); stop.complete(Unit) } else others.incrementAndGet()
            }
            assertEquals(200, peer.outcomes().size)
        }
    }

    @Test fun deliveryCrossingDrainRespectsNegotiatedCapability() = runBlocking {
        for (batch in listOf(false, true)) for (capable in listOf(true, false)) {
            val stop = CompletableDeferred<Unit>()
            val peer = PrefetchPeer(capable, total = 2, crossing = stop)
            val started = AtomicInteger()
            withClient(peer) { sdk ->
                if (batch) sdk.subscribeBatch("orders", Text, concurrency = 2, drain = stop) { records ->
                    records.map { started.incrementAndGet(); Decision.SUCCESS }
                } else sdk.subscribe("orders", Text, concurrency = 2, drain = stop) { started.incrementAndGet() }
            }
            assertEquals(if (capable) 0 else 2, started.get())
            val expected = if (capable) Processing.PROCESSING_NOT_STARTED else Processing.PROCESSING_SUCCESS
            assertEquals(mapOf(0 to expected, 1 to expected), peer.outcomes())
            assertEquals(2, peer.frames.sumOf { it.size })
        }
    }

    @Test fun drainReturnsEventsThatNeverStarted() = runBlocking {
        val peer = PrefetchPeer(returnsUnstarted = true, total = 200)
        withClient(peer) { client ->
            val stop = CompletableDeferred<Unit>()
            val started = CopyOnWriteArrayList<Int>()
            client.subscribe("orders", Text, concurrency = 2, drain = stop) {
                started += it.id.toInt()
                if (started.size == 2) stop.complete(Unit)
                stop.await()
                delay(20)
            }
            assertEquals(listOf(0, 1), started.sorted())
            val outcomes = peer.outcomes()
            assertEquals(66, outcomes.size)
            assertEquals(setOf(0, 1), outcomes.filterValues { it == Processing.PROCESSING_SUCCESS }.keys)
            assertEquals(64, outcomes.values.count { it == Processing.PROCESSING_NOT_STARTED })
        }
    }

    @Test fun sidecarDrainReturnsWaitingEvents() = runBlocking {
        val retire = CompletableDeferred<Unit>()
        val peer = PrefetchPeer(returnsUnstarted = true, total = 200, retire = retire)
        withClient(peer) { client ->
            val stop = CompletableDeferred<Unit>()
            val started = CopyOnWriteArrayList<Int>()
            client.subscribe("orders", Text, concurrency = 2, drain = stop) {
                started += it.id.toInt()
                if (started.size == 2) retire.complete(Unit)
                client.subscriptionStates.first { all -> all["orders"] == SubscriptionState.DRAINING }
                // Stop the application only after the waiting events went back by themselves.
                if (it.id == "1") { while (peer.outcomes().size < 65) delay(1); stop.complete(Unit) }
            }
            assertEquals(listOf(0, 1), started.sorted())
            assertEquals(64, peer.outcomes().values.count { it == Processing.PROCESSING_NOT_STARTED })
        }
    }

    @Test fun sidecarDrainLetsRunningBatchFinish() = runBlocking {
        val retire = CompletableDeferred<Unit>()
        val peer = PrefetchPeer(returnsUnstarted = true, total = 2, retire = retire)
        withClient(peer) { client ->
            val stop = CompletableDeferred<Unit>()
            client.subscribeBatch("orders", Text, concurrency = 2, drain = stop) { batch ->
                retire.complete(Unit)
                client.subscriptionStates.first { it["orders"] == SubscriptionState.DRAINING }
                stop.complete(Unit)
                batch.map { Decision.SUCCESS }
            }
            assertEquals(listOf(Processing.PROCESSING_SUCCESS, Processing.PROCESSING_SUCCESS),
                peer.frames.flatten().map { it.outcome })
        }
    }

    @Test fun errorAfterDrainKeepsItsMeaning() = runBlocking {
        val peer = LifecyclePeer()
        withClient(peer) { sdk ->
            val stop = CompletableDeferred<Unit>()
            val job = launch { sdk.subscribe("expired", Text, drain = stop) { fail("unexpected event") } }
            while (peer.opens.get() < 2) delay(1)
            stop.complete(Unit)
            job.join()
            assertEquals(SubscriptionState.STOPPED, sdk.subscriptionStates.value["expired"])
            val failure = runCatching { sdk.subscribe("blocked", Text) { fail("unexpected event") } }.exceptionOrNull()
            assertEquals(Status.Code.FAILED_PRECONDITION, Status.fromThrowable(failure!!).code)
            assertEquals(SubscriptionState.FAILED, sdk.subscriptionStates.value["blocked"])
        }
    }

    @Test fun failingHandlerStartsNoWaitingEvent() = runBlocking {
        withClient(PrefetchPeer(returnsUnstarted = true, total = 200)) { client ->
            val started = AtomicInteger()
            val failure = assertFailsWith<IllegalStateException> {
                client.subscribe("orders", Text, concurrency = 2) {
                    started.incrementAndGet()
                    // The other events arrive meanwhile.
                    if (it.id == "0") { delay(50); error("broken handler") }
                    withContext(NonCancellable) { delay(100) }
                }
            }
            assertEquals("broken handler", failure.message)
            assertEquals(2, started.get())
        }
    }

    @Test fun olderSidecarGetsNoExtraCredit() = runBlocking {
        val peer = PrefetchPeer(returnsUnstarted = false, total = 100)
        withClient(peer) { client ->
            val stop = CompletableDeferred<Unit>()
            val handled = AtomicInteger()
            client.subscribe("orders", Text, concurrency = 4, drain = stop) {
                if (handled.incrementAndGet() == 10) stop.complete(Unit)
                delay(1)
            }
            assertEquals(listOf(0, 4), peer.credits.toList())
            assertTrue(peer.outcomes().values.all { it == Processing.PROCESSING_SUCCESS })
        }
    }

    @Test fun sidecarCanAllowLess() = runBlocking {
        for (batch in listOf(false, true)) {
            val peer = PrefetchPeer(returnsUnstarted = true, total = 50, ceiling = window(5, 4096))
            withClient(peer) { client ->
                val stop = CompletableDeferred<Unit>()
                val handled = AtomicInteger()
                fun handle(events: Int) { if (handled.addAndGet(events) == 50) stop.complete(Unit) }
                if (batch) client.subscribeBatch("orders", Text, drain = stop) { all ->
                    handle(all.size)
                    all.map { Decision.SUCCESS }
                } else client.subscribe("orders", Text, drain = stop) { handle(1) }
                assertEquals(50, handled.get())
                assertEquals(listOf(0, 5), peer.credits.toList())
            }
        }
        // Without credit no event would ever come, and nobody would know why.
        for (nothing in listOf(window(0, 4096), window(5, 0), window(0, 0))) {
            withClient(PrefetchPeer(returnsUnstarted = true, total = 1, ceiling = nothing)) { client ->
                val failure = assertFailsWith<IllegalStateException> { client.subscribe("orders", Text) { fail("unexpected event") } }
                assertEquals("The sidecar does not allow any events for orders.", failure.message)
            }
        }
    }

    @Test fun busySubscriptionLeavesRoomForOtherWork() = runBlocking {
        val peer = PrefetchPeer(returnsUnstarted = true, total = 640)
        withClient(peer) { client ->
            val stop = CompletableDeferred<Unit>()
            var turns = 0
            var seen = 0
            var streak = 0
            var longest = 0
            var handled = 0
            // Everything here shares one thread.
            val other = launch { while (isActive) { turns++; yield() } }
            client.subscribe("orders", Text, concurrency = 4, drain = stop) {
                if (turns != seen) { seen = turns; streak = 0 }
                longest = maxOf(longest, ++streak)
                if (++handled == 640) stop.complete(Unit)
            }
            other.cancelAndJoin()
            assertEquals(640, handled)
            assertTrue(longest <= 4, "$longest events in a row")
        }
    }

    @Test fun batchHandlerKeepsItsLimit() = runBlocking {
        val peer = PrefetchPeer(returnsUnstarted = true, total = 20)
        // Batches still get only what they can handle at once.
        withClient(peer) { client ->
            val stop = CompletableDeferred<Unit>()
            val sizes = CopyOnWriteArrayList<Int>()
            client.subscribeBatch("orders", Text, concurrency = 5, drain = stop) { batch ->
                sizes += batch.size
                if (sizes.sum() == 20) stop.complete(Unit)
                batch.map { Decision.SUCCESS }
            }
            assertEquals(listOf(0, 5), peer.credits.toList())
            assertTrue(sizes.all { it <= 5 }, "$sizes")
            assertTrue(peer.outcomes().size == 20 && peer.outcomes().values.all { it == Processing.PROCESSING_SUCCESS })
        }
    }
}
