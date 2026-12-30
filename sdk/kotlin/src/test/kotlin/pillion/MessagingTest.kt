package pillion

import com.google.protobuf.ByteString
import io.grpc.Status
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import sidecar.v1.*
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
        requests.takeWhile { frame ->
            if (frame.hasOpen()) {
                val n = opens.incrementAndGet()
                val name = frame.open.binding.name
                when (name) {
                    "busy" -> throw Status.ALREADY_EXISTS.asException()
                    "offline" -> throw Status.UNAVAILABLE.asException()
                    "denied" -> throw Status.PERMISSION_DENIED.asException()
                }
                if (frame.open.hasCapacity() && frame.open.capacity.records == 0 && frame.open.capacity.bytesLimit == 0L) {
                    pausedOpens.incrementAndGet()
                }
                val mode = if (name == "changed" && n == 1) Ordering.ORDERING_PARTITION else Ordering.ORDERING_NONE
                val opened = Subscribed.newBuilder().setStream(session).setOrdering(mode)
                emit(SubscribeResponse.newBuilder().setOpened(opened).build())
                if (n == 1 && name == "restart") {
                    emit(SubscribeResponse.newBuilder().setDrain(Drain.getDefaultInstance()).build())
                    finishDrain.await()
                    emit(drained)
                    return@takeWhile false
                }
            }
            if (frame.hasCapacity()) {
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

class MessagingTest {
    @Test fun requiredOrderIsRecheckedBeforeCreditOnEveryOpen() = runBlocking {
        val peer = LifecyclePeer()
        withClient(peer) { sdk ->
            val failure = assertFailsWith<IllegalStateException> {
                sdk.subscribe("changed", Text, requirePartitionOrder = true) { fail("unexpected delivery") }
            }
            assertEquals("Subscription requires partition ordering", failure.message)
            assertEquals(2, peer.opens.get())
            assertEquals(2, peer.pausedOpens.get())
            assertEquals(1, peer.grants.get())
            assertEquals(SubscriptionState.FAILED, sdk.subscriptionStates.value["changed"])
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
            for ((name, code) in mapOf("busy" to Status.Code.ALREADY_EXISTS, "denied" to Status.Code.PERMISSION_DENIED)) {
                val err = assertFails { sdk.subscribe(name, Text) { } }
                assertEquals(code, Status.fromThrowable(err).code)
                assertEquals(SubscriptionState.FAILED, sdk.subscriptionStates.value[name])
            }
            assertEquals(2, peer.opens.get())
        }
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

    @Test fun handlerUnavailableIsNotATransportRetry() = runBlocking {
        val peer = Faults()
        withClient(peer) { sdk ->
            val err = assertFails { sdk.subscribe("in", Text) { throw Status.UNAVAILABLE.asRuntimeException() } }
            assertEquals(Status.Code.UNAVAILABLE, Status.fromThrowable(err).code)
            assertEquals(SubscriptionState.FAILED, sdk.subscriptionStates.value["in"])
            assertEquals(2, peer.subscriptions.get()) // First RPC failed, second reached the handler.
            assertEquals(0, peer.successes.get())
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
}
