import kotlinx.coroutines.*
import kotlinx.coroutines.flow.first
import pillion.*
import java.nio.file.FileAlreadyExistsException
import java.nio.file.Files
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.time.TimeSource

// Docker fixture only. The test JVM controls the sidecar child, never Kafka.
private fun process(vararg args: String) = ProcessBuilder(*args).inheritIO().start()

private suspend fun Process.exitWithin(seconds: Long): Int {
    try {
        return withTimeout(seconds * 1000) {
            while (isAlive) delay(25)
            exitValue()
        }
    } finally {
        if (isAlive) destroyForcibly()
    }
}

private suspend fun startSidecar(): Process {
    val child = process("./sidecar", "local.json")
    try {
        withTimeout(15000) {
            while (process("./sidecar", "-action=probe", "local.json").exitWithin(5) != 0) {
                check(child.isAlive) { "Sidecar exited during startup" }
                delay(100)
            }
        }
        return child
    } catch (failure: Throwable) {
        child.destroyForcibly()
        throw failure
    }
}

private suspend fun checkpoint(ledger: Int, analytics: Int = ledger) {
    check(process("./verify", "-checkpoint", ledger.toString(), analytics.toString()).exitWithin(80) == 0)
}

// Continue from the two independent group checkpoints left by the 132-event sample.
suspend fun runLifecycle(codec: Codec<Transfer>, broken: Codec<Transfer>) = withTimeout(190_000) {
    val stop = CompletableDeferred<Unit>()
    val applied = CompletableDeferred<Unit>()
    val attempts = AtomicInteger()
    val effects = Files.createTempDirectory("sidecar-effects")
    var child = startSidecar()
    try {
        Messaging("transfers-v1").use { sdk ->
            val bindings = listOf("ledger", "analytics")
            suspend fun expectState(expected: SubscriptionState) = withTimeout(10000) {
                sdk.subscriptionStates.first { states -> bindings.all { states[it] == expected } }
                println("LIFECYCLE_STATE both=$expected")
            }
            val workers = bindings.map { binding ->
                launch {
                    sdk.subscribe(binding, codec, requirePartitionOrder = binding == "ledger", concurrency = 1, drain = stop) { event ->
                        check(event.source == "urn:local:transfers" && event.id in setOf("before", "crash", "after"))
                        val crash = binding == "ledger" && event.id == "crash"
                        val first = crash && attempts.incrementAndGet() == 1
                        println("HANDLER_START binding=$binding id=${event.id}")
                        try {
                            Files.createFile(effects.resolve("$binding-${event.id}"))
                            check(!crash || first) { "Effect missing on redelivery" }
                        } catch (_: FileAlreadyExistsException) {
                            check(crash && !first) { "Unexpected repeated effect" }
                        }
                        if (first) {
                            applied.complete(Unit)
                            awaitCancellation() // Hold the first attempt before any ACK can be sent.
                        }
                        println("HANDLER_COMPLETE binding=$binding id=${event.id}")
                    }
                    check(stop.isCompleted) { "$binding subscription returned during sidecar-only shutdown" }
                }
            }
            suspend fun publish(id: String) {
                // A fresh publisher avoids retrying a write on a stale transport.
                Messaging("transfers-v1").use { publisher ->
                    val receipt = publisher.publish("transfers", codec, Outgoing(id, Transfer(1, 200, "EUR")))
                    check(receipt.outcome == Outcome.PUBLISHED) { "Unconfirmed sentinel $id" }
                }
            }
            publish("before")
            checkpoint(133)
            expectState(SubscriptionState.OPEN)
            Messaging("transfers-v1").use { rival ->
                for (name in listOf("ledger", "missing")) {
                    val failure = withTimeout(5000) {
                        runCatching { rival.subscribe(name, codec) { error("Unexpected delivery") } }.exceptionOrNull()
                    }
                    check(failure != null && rival.subscriptionStates.value[name] == SubscriptionState.FAILED)
                }
                println("COMPETING_AND_MISSING_OK")
            }
            val graceful = TimeSource.Monotonic.markNow()
            child.destroy()
            check(child.exitWithin(25) == 0) { "Sidecar did not stop cleanly" }
            expectState(SubscriptionState.RECONNECTING)
            child = startSidecar()
            publish("crash")
            applied.await()
            checkpoint(133, 134)
            expectState(SubscriptionState.OPEN)
            println("GRACEFUL_RESTART_OK elapsed_ms=${graceful.elapsedNow().inWholeMilliseconds}")
            val forced = TimeSource.Monotonic.markNow()
            child.destroyForcibly()
            check(child.exitWithin(10) != 0)
            expectState(SubscriptionState.RECONNECTING)
            child = startSidecar()
            publish("after")
            checkpoint(135)
            expectState(SubscriptionState.OPEN)
            val forcedMillis = forced.elapsedNow().inWholeMilliseconds
            check(attempts.get() == 2 && Files.list(effects).use { it.count() } == 6L)
            check(workers.all { it.isActive })
            stop.complete(Unit)
            withTimeout(15000) { workers.joinAll() }
            expectState(SubscriptionState.STOPPED)

            // A broken application reader must surface even while the sidecar is healthy.
            publish("repair")
            val failed = withTimeout(20000) {
                runCatching { sdk.subscribe("ledger", broken) { error("Unexpected delivery") } }.exceptionOrNull()
            }
            check(failed?.message == "reader failed" && sdk.subscriptionStates.value["ledger"] == SubscriptionState.FAILED)
            check(process("./sidecar", "-action=probe", "local.json").exitWithin(5) == 0)
            checkpoint(135)
            val repaired = CompletableDeferred<Unit>()
            sdk.subscribe("ledger", codec, drain = repaired) {
                check(it.id == "repair")
                repaired.complete(Unit)
            }
            checkpoint(136, 135)
            println("READER_RECOVERY_OK")

            // A handler that throws gets the event three times. Then the application gets its exception.
            publish("failing")
            val tried = mutableListOf<Int>()
            val stopped = withTimeout(20000) {
                runCatching {
                    sdk.subscribe("ledger", codec) {
                        tried += it.attempt
                        error("attempt ${it.attempt} of ${it.id}")
                    }
                }.exceptionOrNull()
            }
            check(stopped is HandlerFailed && stopped.eventId == "failing" && stopped.cause?.message == "attempt 3 of failing")
            check(tried == listOf(1, 2, 3) && sdk.subscriptionStates.value["ledger"] == SubscriptionState.FAILED)
            checkpoint(136, 135)
            val fixed = CompletableDeferred<Unit>()
            sdk.subscribe("ledger", codec, drain = fixed) {
                check(it.id == "failing" && it.attempt == 1)
                fixed.complete(Unit)
            }
            checkpoint(137, 135)
            println("HANDLER_FAILURE_OK attempts=${tried.size} message=${stopped.message}")

            // A web service publishes from every request.
            Messaging("transfers-v1").use { publisher ->
                val receipts = withTimeout(30000) {
                    List(200) { async { publisher.publish("transfers", codec, Outgoing("many-$it", Transfer(1, 200, "EUR"))) } }.awaitAll()
                }
                check(receipts.all { it.outcome == Outcome.PUBLISHED }) { "$receipts" }
            }
            println("MANY_PUBLISHERS_OK calls=200")
            println("LIFECYCLE_OK subscriptions=2 effects=6 replay_attempts=2 forced_ms=$forcedMillis")
        }
    } finally {
        child.destroy()
        if (!child.waitFor(20, TimeUnit.SECONDS)) child.destroyForcibly()
    }
}
