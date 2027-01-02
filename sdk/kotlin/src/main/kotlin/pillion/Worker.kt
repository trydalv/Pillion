package pillion

import kotlinx.coroutines.*
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.system.exitProcess

/** The subscriptions of a process that only handles events. See [runWorker]. */
class Worker internal constructor(
    /** For handlers that also publish. It stays open until the last handler has finished. */
    val messaging: Messaging
) {
    internal class Subscription(val name: String, val run: suspend (Deferred<Unit>) -> Unit)
    internal val subscriptions = mutableListOf<Subscription>()

    /** Without [requireOrder], the handler accepts every order that the sidecar is configured for. */
    fun <T : Any> subscribe(
        name: String, codec: Codec<T>, requireOrder: EventOrder? = null, concurrency: Int = 8,
        handler: suspend (Incoming<T>) -> Unit
    ) = add(name) { drain ->
        if (requireOrder == null) messaging.subscribe(name, codec, concurrency, drain, handler)
        else messaging.subscribe(name, codec, requireOrder, concurrency, drain, handler)
    }

    /** See [Messaging.subscribeBatch] for what the handler returns. */
    fun <T : Any> subscribeBatch(
        name: String, codec: Codec<T>, requireOrder: EventOrder? = null, concurrency: Int = 8,
        handler: suspend (List<Incoming<T>>) -> List<Decision>
    ) = add(name) { drain ->
        if (requireOrder == null) messaging.subscribeBatch(name, codec, concurrency, drain, handler)
        else messaging.subscribeBatch(name, codec, requireOrder, concurrency, drain, handler)
    }

    private fun add(name: String, run: suspend (Deferred<Unit>) -> Unit) {
        require(subscriptions.none { it.name == name }) { "Subscription $name is there twice" }
        subscriptions += Subscription(name, run)
    }
}

/**
 * Runs a process that only handles events, and never returns. [setup] names the subscriptions.
 *
 * - On SIGTERM, running handlers get [drainMillis] to finish and no new ones start. Keep this
 *   well below the grace period of the pod, because the sidecar stops after the application.
 * - If a subscription ends for any other reason, the others stop in the same way and the
 *   process exits with code 1. Kubernetes then starts it again, and a rollout does not go on.
 *   A lost connection to the sidecar is not such a reason. The subscription opens again.
 *
 * A custom [onFailure] receives the original exception. By default the worker reports
 * the failure type or gRPC status to standard error and omits exception messages.
 */
fun runWorker(
    catalog: String, port: Int = 7000, drainMillis: Long = 30_000,
    onFailure: (String, Throwable) -> Unit = ::printFailure,
    setup: Worker.() -> Unit
): Nothing {
    val finished = CountDownLatch(1)
    try {
        require(drainMillis > 0) { "drainMillis must be positive" }
        val worker = Worker(Messaging(catalog, port)).apply(setup)
        require(worker.subscriptions.isNotEmpty()) { "The worker has no subscription" }
        val stop = CompletableDeferred<Unit>()
        Runtime.getRuntime().addShutdownHook(Thread {
            stop.complete(Unit)
            // The worker keeps the limit itself. The second is for reporting.
            finished.await(drainMillis + 1000, TimeUnit.MILLISECONDS)
        })
        worker.run(stop, drainMillis, onFailure)
    } catch (e: Throwable) {
        onFailure("The worker could not run", e)
    } finally {
        finished.countDown()
        // Only a failure gets here while the process is not stopping already. During
        // SIGTERM this waits for the shutdown hooks and does not change the exit code.
        exitProcess(1)
    }
}

private fun Worker.run(stop: CompletableDeferred<Unit>, drainMillis: Long, onFailure: (String, Throwable) -> Unit) {
    // Not a child of this call. A handler that ignores its cancellation must not hold up the exit.
    val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    val jobs = subscriptions.map { subscription ->
        scope.launch {
            try {
                subscription.run(stop)
                check(stop.isCompleted) { "The subscription ended although nobody stopped it" }
            } catch (e: Throwable) {
                try { onFailure("Subscription ${subscription.name} failed", e) } finally { stop.complete(Unit) }
            }
        }
    }
    runBlocking {
        stop.await()
        withTimeoutOrNull(drainMillis) { jobs.joinAll() }
    } ?: onFailure("The worker stopped with unfinished handlers",
        IllegalStateException("They did not finish within $drainMillis ms. Their events are delivered again."))
}

private fun printFailure(message: String, failure: Throwable) {
    // Exception messages, status descriptions and nested causes can contain application data.
    val reason = when (failure) {
        is io.grpc.StatusException -> failure.status.code.name
        is io.grpc.StatusRuntimeException -> failure.status.code.name
        else -> failure.javaClass.name.substringAfterLast('.').take(64)
    }
    System.err.println("$message: $reason")
}
