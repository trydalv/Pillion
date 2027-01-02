package pillion

import com.google.protobuf.ByteString
import io.grpc.ConnectivityState
import io.grpc.ManagedChannelBuilder
import io.grpc.Metadata
import io.grpc.Status
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.*
import kotlinx.coroutines.selects.onTimeout
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.sync.Semaphore
import sidecar.v1.*
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.coroutines.resume
import kotlin.random.Random
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock

/**
 * The order a handler relies on. PARTITION runs one event per partition at a time, as written.
 * KEY runs one event per key at a time within a partition. Events without a key share one order.
 * A sidecar with partition order also satisfies KEY.
 */
enum class EventOrder { KEY, PARTITION }

/** OPEN means that the sidecar accepted the stream. It does not imply Kafka assignment. */
enum class SubscriptionState { CONNECTING, OPEN, DRAINING, RECONNECTING, STOPPED, FAILED }

/** Whether opening the subscription again can help. */
internal fun connectionLost(status: Status) = when (status.code) {
    Status.Code.UNAVAILABLE, Status.Code.DEADLINE_EXCEEDED -> true
    // gRPC reports this for a call that starts while the connection closes. An answer from the sidecar has no cause.
    Status.Code.UNKNOWN -> status.cause is java.nio.channels.ClosedChannelException
    else -> false
}

/** One reusable local channel. All calls use logical bindings from the platform configuration. */
class Messaging(
    private val catalog: String,
    port: Int = 7000,
    private val timeoutMillis: Long = 30_000
) : AutoCloseable {
    init { require(catalog.isNotBlank() && "@sha256:" !in catalog && port in 1..65535 && timeoutMillis > 0) }
    private val channel = ManagedChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build()
    private val client = EventServiceGrpcKt.EventServiceCoroutineStub(channel)

    private val closing = CompletableDeferred<Unit>()
    private val states = MutableStateFlow<Map<String, SubscriptionState>>(emptyMap())
    /** Last observed state of each logical subscription on this client. */
    val subscriptionStates = states.asStateFlow()

    init { CoroutineScope(Dispatchers.Default).launch { keepReconnecting() } }

    /**
     * After failed attempts gRPC waits up to two minutes before it connects again, and every call fails meanwhile.
     * That protects distant servers. The sidecar is in the same pod, so try every second until it is back.
     */
    private suspend fun keepReconnecting() {
        while (true) {
            when (val state = channel.getState(false)) {
                ConnectivityState.SHUTDOWN -> return
                // The channel can keep this state while it tries, so do not wait for another one.
                ConnectivityState.TRANSIENT_FAILURE -> {
                    delay(1000)
                    channel.resetConnectBackoff()
                }
                else -> suspendCancellableCoroutine { next ->
                    channel.notifyWhenStateChanged(state) { next.resume(Unit) }
                }
            }
        }
    }

    override fun close() {
        closing.complete(Unit)
        channel.shutdownNow()
    }

    private fun binding(name: String, codec: Codec<*>): Open {
        require(name.isNotBlank())
        val digest = (codec as? AvroCodec<*>)?.catalogDigest
        val id = if (digest == null) catalog else "$catalog@sha256:$digest"
        return Open.newBuilder().setName(name).setCatalog(id).build()
    }

    suspend fun <T : Any> publish(name: String, codec: Codec<T>, event: Outgoing<T>): Receipt {
        var receipt: Receipt? = null
        try {
            publishAll(name, codec, flowOf(event)).collect { receipt = it }
        } catch (e: Exception) {
            currentCoroutineContext().ensureActive()
            // Loss during final drain cannot undo an already received delivery report.
            return receipt ?: throw e
        }
        return checkNotNull(receipt)
    }

    /** One ordered batch in flight. Never resubmit attempts after a transport failure. */
    @OptIn(ExperimentalCoroutinesApi::class)
    fun <T : Any> publishAll(
        name: String, codec: Codec<T>, events: Flow<Outgoing<T>>,
        batchSize: Int = 64, lingerMillis: Long = 1
    ): Flow<Receipt> = flow {
        require(batchSize in 1..1024 && lingerMillis in 0..1000)
        coroutineScope {
            val tx = Channel<PublishRequest>(1)
            val rx = Channel<PublishResponse>(1)
            val reader = launch {
                try { client.publish(tx.receiveAsFlow()).collect { rx.send(it) } }
                catch (e: Exception) { rx.close(e) }
                finally { rx.close() }
            }
            try {
                tx.send(PublishRequest.newBuilder().setOpen(binding(name, codec)).build())
                val hello = withTimeout(timeoutMillis) { rx.receive() }
                check(hello.hasOpened() && hello.opened.minor == 0 && !hello.opened.session.isEmpty)
                val limits = hello.opened.limits
                val count = minOf(batchSize, limits.maxBatchRecords, limits.ceiling.records)
                val budget = minOf(limits.maxFrameBytes.toLong(), limits.ceiling.bytesLimit)
                check(count > 0 && budget > 0)
                val input = events.buffer(0).produceIn(this)
                var seq = 0L
                var carry: Submission? = null
                var ended = false
                while (!ended || carry != null) {
                    val batch = PublishBatch.newBuilder()
                    var size = 16L
                    var start = 0L
                    while (batch.recordsCount < count) {
                        val item = carry ?: run {
                            val remaining = lingerMillis - (System.nanoTime() - start) / 1_000_000
                            val result = if (batch.recordsCount == 0) input.receiveCatching()
                            else if (remaining <= 0) null
                            else select<kotlinx.coroutines.channels.ChannelResult<Outgoing<T>>?> {
                                input.onReceiveCatching { it }
                                onTimeout(remaining) { null }
                            }
                            result?.exceptionOrNull()?.let { throw it }
                            if (result?.isClosed == true) ended = true
                            result?.getOrNull()?.let {
                                Submission.newBuilder().setAttempt(++seq).setEvent(it.wire(codec)).build()
                            }
                        } ?: break
                        carry = null
                        val bytes = item.serializedSize + 8L
                        if (item.event.serializedSize > limits.maxEventBytes || bytes + 16 > budget) {
                            emit(Receipt(item.event.id, Outcome.REJECTED, "EVENT_TOO_LARGE", false))
                            continue
                        }
                        if (size + bytes > budget) { carry = item; break }
                        if (batch.recordsCount == 0) start = System.nanoTime()
                        size += bytes
                        batch.addRecords(item)
                    }
                    if (batch.recordsCount == 0) continue
                    val pending = batch.recordsList.associateBy { it.attempt }.toMutableMap()
                    val received = mutableMapOf<Long, Receipt>()
                    val failure = try {
                        withTimeout(timeoutMillis) {
                            tx.send(PublishRequest.newBuilder().setBatch(batch).build())
                            while (pending.isNotEmpty()) {
                                val reply = rx.receive()
                                check(reply.hasReceipts() && reply.receipts.recordsCount > 0)
                                for (r in reply.receipts.recordsList) {
                                    val item = checkNotNull(pending.remove(r.attempt))
                                    received[r.attempt] = r.publicReceipt(item.event.id)
                                }
                            }
                        }
                        null
                    } catch (e: Exception) {
                        currentCoroutineContext().ensureActive()
                        e
                    }
                    for (item in batch.recordsList) {
                        emit(received[item.attempt] ?: Receipt(item.event.id, Outcome.UNKNOWN, "STREAM_LOST", false))
                    }
                    if (failure != null) {
                        input.cancel()
                        carry?.let { emit(Receipt(it.event.id, Outcome.REJECTED, "NOT_SENT", true)) }
                        if (!ended) throw PublishInterrupted(failure)
                        return@coroutineScope
                    }
                }
                withTimeout(timeoutMillis) {
                    tx.send(PublishRequest.newBuilder().setDrain(Drain.getDefaultInstance()).build())
                    check(rx.receive().hasDrained())
                }
            } finally {
                tx.cancel()
                reader.cancel()
            }
        }
    }

    suspend fun <T : Any> subscribe(
        name: String, codec: Codec<T>, concurrency: Int = 8,
        drain: Deferred<Unit>? = null, handler: suspend (Incoming<T>) -> Unit
    ) = subscribe(name, codec, false, concurrency, drain, handler)

    suspend fun <T : Any> subscribe(
        name: String, codec: Codec<T>, requirePartitionOrder: Boolean, concurrency: Int = 8,
        drain: Deferred<Unit>? = null, handler: suspend (Incoming<T>) -> Unit
    ) = run(name, codec, partitionOrder(requirePartitionOrder), concurrency, drain, Single(handler))

    suspend fun <T : Any> subscribe(
        name: String, codec: Codec<T>, requireOrder: EventOrder, concurrency: Int = 8,
        drain: Deferred<Unit>? = null, handler: suspend (Incoming<T>) -> Unit
    ) = run(name, codec, requireOrder, concurrency, drain, Single(handler))

    private fun partitionOrder(required: Boolean) = if (required) EventOrder.PARTITION else null

    private sealed interface Work<T : Any>
    private class Single<T : Any>(val handle: suspend (Incoming<T>) -> Unit) : Work<T>
    private class Batch<T : Any>(val handle: suspend (List<Incoming<T>>) -> List<Decision>) : Work<T>

    private fun transition(name: String, state: SubscriptionState) {
        states.update { it + (name to state) }
    }

    // Only failures from the receiving RPC are eligible for automatic retry.
    // A handler can itself call gRPC and throw the same status.
    private class TransportLost(val failure: Throwable) : Exception(failure)

    /** Results correspond to input order. A missing result ends the subscription. An exception fails every event. */
    suspend fun <T : Any> subscribeBatch(
        name: String, codec: Codec<T>, concurrency: Int = 8,
        drain: Deferred<Unit>? = null,
        handler: suspend (List<Incoming<T>>) -> List<Decision>
    ) = subscribeBatch(name, codec, false, concurrency, drain, handler)

    suspend fun <T : Any> subscribeBatch(
        name: String, codec: Codec<T>, requirePartitionOrder: Boolean, concurrency: Int = 8,
        drain: Deferred<Unit>? = null,
        handler: suspend (List<Incoming<T>>) -> List<Decision>
    ) = run(name, codec, partitionOrder(requirePartitionOrder), concurrency, drain, Batch(handler))

    suspend fun <T : Any> subscribeBatch(
        name: String, codec: Codec<T>, requireOrder: EventOrder, concurrency: Int = 8,
        drain: Deferred<Unit>? = null,
        handler: suspend (List<Incoming<T>>) -> List<Decision>
    ) = run(name, codec, requireOrder, concurrency, drain, Batch(handler))

    @OptIn(ExperimentalCoroutinesApi::class)
    private suspend fun <T : Any> run(
        name: String, codec: Codec<T>, required: EventOrder?, concurrency: Int,
        drain: Deferred<Unit>?, work: Work<T>
    ) {
        require(name.isNotBlank() && concurrency in 1..1024)
        states.update { current ->
            val previous = current[name]
            check(previous == null || previous == SubscriptionState.STOPPED || previous == SubscriptionState.FAILED) {
                "Subscription already running on this client"
            }
            current + (name to SubscriptionState.CONNECTING)
        }
        var finalState = SubscriptionState.STOPPED
        try {
            var backoff = 100L
            while (!closing.isCompleted && drain?.isCompleted != true) {
                currentCoroutineContext().ensureActive()
                val started = System.nanoTime()
                try {
                    session(name, codec, required, concurrency, drain, work)
                } catch (e: TransportLost) {
                    currentCoroutineContext().ensureActive()
                    // An interrupted application drain is not a confirmed drain.
                    if (closing.isCompleted || drain?.isCompleted == true) throw e.failure
                }
                if (closing.isCompleted || drain?.isCompleted == true) break

                // A peer-initiated drain retires this session, not the application job.
                transition(name, SubscriptionState.RECONNECTING)
                if (System.nanoTime() - started >= 10_000_000_000L) backoff = 100L
                select<Unit> {
                    closing.onJoin { }
                    if (drain != null) drain.onJoin { }
                    onTimeout(Random.nextLong(backoff / 2, backoff + 1)) { }
                }
                backoff = minOf(5000L, backoff * 2)
            }
        } catch (e: Throwable) {
            if (e !is CancellationException && !closing.isCompleted) finalState = SubscriptionState.FAILED
            throw e
        } finally {
            transition(name, finalState)
        }
    }

    private suspend fun <T : Any> session(
        name: String, codec: Codec<T>, required: EventOrder?, concurrency: Int, drain: Deferred<Unit>?,
        work: Work<T>
    ) = coroutineScope {
        val tx = Channel<SubscribeRequest>(concurrency + 1)
        var credit = 0
        // Zero credit keeps the engine out of the group until it has named its ordering and its limits.
        val open = Subscription.newBuilder().setBinding(binding(name, codec)).setCapacity(Window.getDefaultInstance())
        tx.send(SubscribeRequest.newBuilder().setOpen(open).build())
        var opened = false
        var drained = false
        var returnsUnstarted = false
        var watcher: Job? = null
        val drainLock = Mutex()
        // Set before our Drain is queued, since the sidecar can answer it at once.
        val asked = AtomicBoolean()
        // Events can be returned. The sidecar drains, or our Drain is queued ahead of them.
        val draining = AtomicBoolean()
        suspend fun beginDrain() = drainLock.withLock {
            if (!draining.get()) {
                transition(name, SubscriptionState.DRAINING)
                asked.set(true)
                tx.send(SubscribeRequest.newBuilder().setDrain(Drain.getDefaultInstance()).build())
                draining.set(true)
            }
        }
        val failures = Failures()
        fun result(delivery: Delivery, outcome: Processing, failure: Exception? = null): ProcessingResult {
            failures.running.remove(delivery.token)
            if (outcome == Processing.PROCESSING_RETRY || outcome == Processing.PROCESSING_REJECT) {
                failures.add(delivery, outcome, failure)
            }
            return ProcessingResult.newBuilder().setToken(delivery.token).setOutcome(outcome)
                .setReason(failure?.code().orEmpty()).build()
        }
        suspend fun report(results: List<ProcessingResult>) {
            currentCoroutineContext().ensureActive()
            if (drain?.isCompleted == true) beginDrain()
            tx.send(SubscribeRequest.newBuilder().setResults(Results.newBuilder().addAllRecords(results)).build())
        }
        // An application's own cancellation ends the subscription, not just one event.
        suspend fun <R> handling(block: suspend () -> R): R = try {
            // A handler can swallow its cancellation. Its result must not count then.
            block().also { currentCoroutineContext().ensureActive() }
        } catch (e: CancellationException) {
            if (this@coroutineScope.isActive) this@coroutineScope.cancel(e)
            throw e
        }
        // An exception from the handler is a failed attempt. The sidecar decides whether
        // there is another one. A timeout inside the handler counts too, although it is a
        // cancellation. An Error is not a failed attempt and ends the subscription at once.
        suspend fun failure(block: suspend () -> Unit): Exception? = try {
            block()
            null
        } catch (e: Exception) {
            currentCoroutineContext().ensureActive()
            val counts = when {
                e is RetryEvent || e is RejectEvent -> true
                failures.limit == 0 -> false // an older sidecar cannot tell which event ended the stream
                else -> e !is CancellationException || e is TimeoutCancellationException
            }
            if (!counts) throw e
            e
        }
        val permits = Semaphore(concurrency)
        // Credit bounds both queues. Events wait here until one of the handlers is free.
        val ready = Channel<Delivery>(Channel.UNLIMITED)
        val settled = Channel<ProcessingResult>(Channel.UNLIMITED)
        // Decide at handler admission, including deliveries that crossed the drain in transit.
        suspend fun returnUnstarted(): Boolean {
            if (!returnsUnstarted) return false
            if (drain?.isCompleted == true) beginDrain()
            return draining.get()
        }
        fun startHandlers(work: Single<T>) {
            repeat(concurrency) {
                launch {
                    for (delivery in ready) {
                        settled.send(if (returnUnstarted()) {
                            result(delivery, Processing.PROCESSING_NOT_STARTED)
                        } else handling {
                            val event = delivery.event.read(codec, delivery.attempt)
                            failures.running[delivery.token] = delivery.event.id
                            val failure = failure { work.handle(event) }
                            result(delivery, when (failure) {
                                null -> Processing.PROCESSING_SUCCESS
                                is RejectEvent -> Processing.PROCESSING_REJECT
                                else -> Processing.PROCESSING_RETRY
                            }, failure)
                        })
                        // Give other coroutines a turn. A handler that never suspends
                        // would otherwise keep its thread until the queue is empty.
                        yield()
                    }
                }
            }
            launch {
                for (first in settled) {
                    val results = mutableListOf(first)
                    while (results.size < 1024) results += settled.tryReceive().getOrNull() ?: break
                    report(results)
                }
            }
        }
        try {
            client.subscribe(tx.receiveAsFlow()).catch { e ->
                if (e is io.grpc.StatusException || e is io.grpc.StatusRuntimeException) {
                    val status = Status.fromThrowable(e)
                    when {
                        connectionLost(status) -> throw TransportLost(e)
                        status.code == Status.Code.ABORTED -> throw failures.explain(name, e)
                        else -> throw e
                    }
                }
                throw e
            }.collect { reply ->
                check(!drained) { "Frame after drain completion" }
                when {
                    reply.hasOpened() -> {
                        check(!opened && reply.opened.stream.minor == 0 && !reply.opened.stream.session.isEmpty)
                        val ordering = reply.opened.ordering
                        check(ordering == Ordering.ORDERING_NONE || ordering == Ordering.ORDERING_KEY ||
                            ordering == Ordering.ORDERING_PARTITION) {
                            "The sidecar uses an ordering that this SDK does not support. Update the SDK."
                        }
                        // Keep events waiting behind the running handlers, so that one
                        // exchange carries many and a free handler never waits for one.
                        // Without a way to return them, shutdown would have to handle all.
                        returnsUnstarted = reply.opened.returnsUnstarted
                        val prefetch = work is Single && returnsUnstarted
                        val limit = reply.opened.stream.limits.ceiling
                        credit = minOf(if (prefetch) concurrency + PREFETCH else concurrency, limit.records)
                        val bytes = minOf(16L shl 20, limit.bytesLimit)
                        check(credit > 0 && bytes > 0) { "The sidecar does not allow any events for $name." }
                        val accepted = when (required) {
                            EventOrder.PARTITION -> ordering == Ordering.ORDERING_PARTITION
                            EventOrder.KEY -> ordering != Ordering.ORDERING_NONE
                            null -> true
                        }
                        failures.limit = reply.opened.maxAttempts
                        check(accepted) {
                            val needed = if (required == EventOrder.KEY) "key or partition" else "partition"
                            val offered = ordering.name.removePrefix("ORDERING_").lowercase()
                            "Subscription $name requires $needed ordering, but the sidecar uses $offered. " +
                                "Change Ordering in the sidecar configuration or the required order."
                        }
                        if (drain?.isCompleted != true) {
                            val window = Window.newBuilder().setRecords(credit).setBytesLimit(bytes)
                            tx.send(SubscribeRequest.newBuilder().setCapacity(window).build())
                        }
                        opened = true
                        transition(name, SubscriptionState.OPEN)
                        if (work is Single) startHandlers(work)
                        if (drain != null) watcher = launch {
                            drain.join()
                            beginDrain()
                        }
                    }
                    !opened -> error("Missing subscription open")
                    reply.hasBatch() -> {
                        val deliveries = reply.batch.recordsList
                        check(deliveries.size in 1..credit)
                        when (work) {
                            is Single -> deliveries.forEach { ready.send(it) }
                            is Batch -> {
                                permits.acquire()
                                launch {
                                    try {
                                        if (returnUnstarted()) {
                                            report(deliveries.map { result(it, Processing.PROCESSING_NOT_STARTED) })
                                            return@launch
                                        }
                                        handling {
                                            val events = deliveries.map { it.event.read(codec, it.attempt) }
                                            deliveries.forEach { failures.running[it.token] = it.event.id }
                                            var decisions = events.map { Decision.RETRY }
                                            val failure = failure { decisions = work.handle(events) }
                                            check(decisions.size == deliveries.size) { "One decision required per event" }
                                            report(deliveries.zip(decisions).map { (d, action) -> result(d, action.wire(), failure) })
                                        }
                                    } finally { permits.release() }
                                }
                            }
                        }
                    }
                    // Never wait for the lock here. Its holder can be waiting for room
                    // in tx, which nothing empties once the stream has ended.
                    reply.hasDrain() -> {
                        transition(name, SubscriptionState.DRAINING)
                        draining.set(true)
                    }
                    reply.hasDrained() -> {
                        check(asked.get() || draining.get()) { "Unsolicited drain completion" }
                        drained = true
                    }
                    reply.hasStatus() -> Unit
                    else -> error("Unknown subscription frame")
                }
            }
            check(drained) { "Stream ended before drain" }
        } finally {
            watcher?.cancel()
            ready.cancel()
            settled.cancel()
            tx.cancel()
        }
    }
}

/** Remembers why events failed, so that the application gets its own exception when the sidecar stops. */
private class Failures {
    private class Failure(val id: String, val cause: Throwable?)
    @Volatile var limit = 0

    /** The IDs of the events in the handlers. One that takes too long has no exception. */
    val running = ConcurrentHashMap<ByteString, String>()

    // Rejected events can go to quarantine without ending the subscription. The one
    // that ends it is among the last 500, because the sidecar takes no more at a time.
    private val last = object : LinkedHashMap<ByteString, Failure>() {
        override fun removeEldestEntry(eldest: Map.Entry<ByteString, Failure>) = size > 500
    }

    @Synchronized fun add(delivery: Delivery, outcome: Processing, cause: Throwable?) {
        if (outcome == Processing.PROCESSING_REJECT || delivery.attempt >= limit) {
            last[delivery.token] = Failure(delivery.event.id, cause)
        }
    }

    @Synchronized fun explain(name: String, status: Throwable): Throwable {
        val token = ByteString.copyFrom(Status.trailersFromThrowable(status)?.get(failedToken) ?: return status)
        val failure = last[token] ?: running[token]?.let { Failure(it, null) } ?: return status
        val reason = Status.fromThrowable(status).description
        return HandlerFailed("Subscription $name stopped: $reason", failure.id, failure.cause).apply { addSuppressed(status) }
    }
}
private val failedToken = Metadata.Key.of("sidecar-token-bin", Metadata.BINARY_BYTE_MARSHALLER)

// The sidecar logs this. Only the type, because a message can contain customer data.
private fun Exception.code(): String {
    val failure = if (this is RetryEvent || this is RejectEvent) cause ?: this else this
    return failure.javaClass.name.substringAfterLast('.').filter { it.code < 128 }.take(64)
}

// Matches the largest delivery frame of the sidecar.
private const val PREFETCH = 64

private fun Decision.wire() = when (this) {
    Decision.SUCCESS -> Processing.PROCESSING_SUCCESS
    Decision.RETRY -> Processing.PROCESSING_RETRY
    Decision.REJECT -> Processing.PROCESSING_REJECT
}

class PublishInterrupted(cause: Throwable) : Exception("Publication stopped after uncertain receipts", cause)

internal fun sidecar.v1.Receipt.publicReceipt(id: String): Receipt {
    val result = when (outcome) {
        Publication.PUBLICATION_PUBLISHED -> Outcome.PUBLISHED
        Publication.PUBLICATION_REJECTED -> Outcome.REJECTED
        else -> Outcome.UNKNOWN
    }
    return Receipt(id, result, reason, result == Outcome.REJECTED && retryable)
}
