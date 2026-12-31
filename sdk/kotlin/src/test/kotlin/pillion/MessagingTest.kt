package pillion

import com.google.protobuf.ByteString
import io.grpc.Status
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import sidecar.v1.*
import java.util.concurrent.CopyOnWriteArrayList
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

/** Sends as many events as the credit allows and records what comes back. */
private class PrefetchPeer(
    private val returnsUnstarted: Boolean, private val total: Int, private val retire: Deferred<Unit>? = null
) : EventServiceGrpcKt.EventServiceCoroutineImplBase() {
    val credits = CopyOnWriteArrayList<Int>()
    val frames = CopyOnWriteArrayList<List<ProcessingResult>>()
    val drained = AtomicBoolean()
    fun outcomes() = frames.flatten().associate { it.token.toStringUtf8().toInt() to it.outcome }

    override fun subscribe(requests: Flow<SubscribeRequest>): Flow<SubscribeResponse> = flow {
        var credit = 0
        var sent = 0
        var open = 0
        suspend fun fill() {
            val batch = Deliveries.newBuilder()
            while (!drained.get() && open < credit && sent < total) {
                val event = Event.newBuilder().setId("$sent").setSource("test").setWriter("text").setPayload(ByteString.EMPTY)
                batch.addRecords(Delivery.newBuilder().setEvent(event).setToken(ByteString.copyFromUtf8("${sent++}")))
                open++
            }
            if (batch.recordsCount > 0) emit(SubscribeResponse.newBuilder().setBatch(batch).build())
        }
        requests.takeWhile { frame ->
            if (frame.hasOpen()) {
                credit = frame.open.capacity.records
                credits += credit
                val opened = Subscribed.newBuilder().setStream(session).setOrdering(Ordering.ORDERING_NONE)
                    .setReturnsUnstarted(returnsUnstarted)
                emit(SubscribeResponse.newBuilder().setOpened(opened).build())
                fill()
            }
            if (frame.hasCapacity()) {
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
            if (frame.hasDrain()) drained.set(true)
            if (drained.get() && open == 0) {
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

class MessagingTest {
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
            assertEquals(listOf(3, 67), peer.credits.toList())
            assertEquals(3, most.get())
            assertEquals((0 until 200).toList(), handled.sorted())
            assertTrue(peer.outcomes().size == 200 && peer.outcomes().values.all { it == Processing.PROCESSING_SUCCESS })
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
            assertEquals(listOf(4), peer.credits.toList())
            assertTrue(peer.outcomes().values.all { it == Processing.PROCESSING_SUCCESS })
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
            assertEquals(listOf(5), peer.credits.toList())
            assertTrue(sizes.all { it <= 5 }, "$sizes")
            assertTrue(peer.outcomes().size == 20 && peer.outcomes().values.all { it == Processing.PROCESSING_SUCCESS })
        }
    }
}
