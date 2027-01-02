package pillion

import com.google.protobuf.ByteString
import io.grpc.Status
import kotlinx.coroutines.*
import kotlinx.coroutines.flow.*
import sidecar.v1.*
import java.io.File
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import kotlin.concurrent.thread
import kotlin.test.*

private object Plain : Codec<String> {
    override val writer = "text"
    override fun encode(value: String) = value.encodeToByteArray()
    override fun decode(writer: String, bytes: ByteArray) = bytes.decodeToString()
}

/** Sends one event to each subscription and drains like the sidecar: after the last result. */
private class WorkerPeer : EventServiceGrpcKt.EventServiceCoroutineImplBase() {
    val opens = AtomicInteger()
    val results = LinkedBlockingQueue<String>()
    val drained = LinkedBlockingQueue<String>()
    val refuse = CompletableDeferred<Unit>()

    override fun subscribe(requests: Flow<SubscribeRequest>): Flow<SubscribeResponse> = channelFlow {
        var name = ""
        var running = false
        var draining = false
        requests.takeWhile { frame ->
            if (frame.hasOpen()) {
                name = frame.open.binding.name
                // The first stream of this one is lost, as after a restart of the sidecar.
                if (opens.incrementAndGet() == 1 && name == "lost") throw Status.UNAVAILABLE.asException()
                val limits = Limits.newBuilder().setMaxBatchRecords(64).setMaxFrameBytes(4096).setMaxEventBytes(1024)
                    .setCeiling(Window.newBuilder().setRecords(64).setBytesLimit(4096))
                send(SubscribeResponse.newBuilder().setOpened(Subscribed.newBuilder().setOrdering(Ordering.ORDERING_KEY)
                    .setStream(Opened.newBuilder().setSession(ByteString.copyFromUtf8("test")).setLimits(limits))).build())
                if (name == "refused") launch { refuse.await(); throw Status.FAILED_PRECONDITION.withDescription("the topic is missing").asException() }
            }
            if (frame.hasCapacity() && name != "refused") {
                running = true
                val event = Event.newBuilder().setId(name).setSource("test")
                send(SubscribeResponse.newBuilder().setBatch(Deliveries.newBuilder().addRecords(
                    Delivery.newBuilder().setEvent(event).setToken(ByteString.copyFromUtf8(name)))).build())
            }
            if (frame.hasResults()) {
                running = false
                results += name
            }
            if (frame.hasDrain()) draining = true
            if (draining && !running) {
                send(SubscribeResponse.newBuilder().setDrained(Drained.getDefaultInstance()).build())
                drained += name
                false
            } else true
        }.collect()
    }
}

/** What an application looks like. It runs in its own process, because a worker ends the process. */
object WorkerApplication {
    @JvmStatic fun main(args: Array<String>) {
        val names = args.drop(2)
        thread { Thread.sleep(600_000) } // must not keep the process alive
        if ("callback" in names) {
            val original = IllegalStateException("handler-marker")
            runWorker("test", args[0].toInt(), onFailure = { _, error ->
                if (error is HandlerFailed && error.cause === original) println("Original cause received")
            }) { subscribe("callback", Plain) { throw original } }
        }
        runWorker("test", args[0].toInt(), drainMillis = args[1].toLong()) {
            if ("unsafe" in names) throw IllegalStateException("outer-marker", Exception("cause-marker")).apply {
                addSuppressed(Exception("suppressed-marker"))
            }
            for (name in names) when (name) {
                "throwing" -> subscribe(name, Plain) { throw IllegalStateException("handler-marker", Exception("nested-marker")) }
                "batch" -> subscribeBatch(name, Plain, EventOrder.KEY) { events -> println("HANDLED $name"); events.map { Decision.SUCCESS } }
                "strict" -> subscribe(name, Plain, EventOrder.PARTITION) { }
                else -> subscribe(name, Plain) {
                    println("HANDLING $name")
                    if (name == "slow") delay(1500)
                    if (name == "stuck") Thread.sleep(600_000)
                    println("HANDLED $name")
                }
            }
        }
    }
}

class WorkerTest {
    private class Application(val process: Process) {
        val lines = LinkedBlockingQueue<String>()
        val all = StringBuffer()
        private val reader = thread { process.inputStream.bufferedReader().forEachLine { lines += it; all.append(it).append('\n') } }

        fun waitFor(line: String) {
            val end = System.nanoTime() + 20_000_000_000
            while (true) {
                val next = lines.poll(end - System.nanoTime(), TimeUnit.NANOSECONDS) ?: fail("no \"$line\" in:\n$all")
                if (next == line) return
            }
        }
        // Process.destroy would also close the output, and with it the last messages.
        fun terminate() = check(process.toHandle().destroy())
        fun exit(): Pair<Int, String> {
            if (!process.waitFor(20, TimeUnit.SECONDS)) fail("still running:\n$all")
            reader.join()
            return process.exitValue() to all.toString()
        }
    }

    private fun run(vararg names: String, drainMillis: Long = 10_000, test: (WorkerPeer, Application) -> Unit) {
        val peer = WorkerPeer()
        val service = if ("throwing" in names || "callback" in names) FailurePeer("event") else peer
        val server = io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder
            .forAddress(java.net.InetSocketAddress("127.0.0.1", 0)).addService(service).build().start()
        val process = ProcessBuilder(File(System.getProperty("java.home"), "bin/java").path, "-cp", System.getProperty("java.class.path"),
            "pillion.WorkerApplication", "${server.port}", "$drainMillis", *names).redirectErrorStream(true).start()
        try { test(peer, Application(process)) } finally {
            process.destroyForcibly()
            server.shutdownNow()
        }
    }

    // 128 and the number of SIGTERM. Every JVM that is stopped this way ends with it.
    private val terminated = 143

    @Test fun sigtermLetsRunningHandlersFinish() = run("slow", "batch") { peer, application ->
        application.waitFor("HANDLING slow")
        application.terminate()
        val (code, output) = application.exit()
        assertEquals(terminated, code, output)
        assertEquals(setOf("slow", "batch"), peer.results.toSet())
        assertEquals(setOf("slow", "batch"), peer.drained.toSet())
        assertFalse("failed" in output || "could not run" in output || "unfinished" in output, output)
    }

    @Test fun refusedSubscriptionEndsTheProcessAfterTheOthersHaveFinished() = run("refused", "slow") { peer, application ->
        application.waitFor("HANDLING slow")
        peer.refuse.complete(Unit)
        val (code, output) = application.exit()
        assertEquals(1, code, output)
        assertTrue("Subscription refused failed" in output && "FAILED_PRECONDITION" in output, output)
        assertFalse("the topic is missing" in output, output)
        assertEquals(listOf("slow"), peer.results.toList())
        assertEquals(listOf("slow"), peer.drained.toList())
    }

    @Test fun stuckHandlerDoesNotKeepTheProcess() {
        for (signal in listOf(true, false)) run("stuck", "refused", drainMillis = 1000) { peer, application ->
            application.waitFor("HANDLING stuck")
            val start = System.nanoTime()
            if (signal) application.terminate() else peer.refuse.complete(Unit)
            val (code, output) = application.exit()
            assertEquals(if (signal) terminated else 1, code, output)
            assertTrue("stopped with unfinished handlers" in output, output)
            assertTrue((System.nanoTime() - start) / 1_000_000 in 900..8000)
            assertTrue(peer.results.isEmpty())
        }
    }

    @Test fun lostSidecarIsNotAFailure() = run("lost") { peer, application ->
        application.waitFor("HANDLED lost")
        assertTrue(application.process.isAlive)
        assertEquals(2, peer.opens.get())
        application.terminate()
        assertEquals(terminated, application.exit().first)
    }

    @Test fun terminalFailureKeepsCausesPrivateUnlessRequested() {
        for (name in listOf("throwing", "callback")) run(name) { _, application ->
            val (code, output) = application.exit()
            assertEquals(1, code, output)
            assertFalse("-marker" in output, output)
            assertContains(output, if (name == "callback") "Original cause received" else "HandlerFailed")
        }
    }

    @Test fun mistakesInTheSetupEndTheProcess() {
        for ((names, message) in mapOf(
            emptyList<String>() to "IllegalArgumentException",
            listOf("slow", "slow") to "IllegalArgumentException",
            listOf("strict") to "IllegalStateException",
            listOf("unsafe") to "IllegalStateException"
        )) run(*names.toTypedArray()) { _, application ->
            val (code, output) = application.exit()
            assertEquals(1, code, output)
            assertTrue(message in output, output)
            assertFalse("-marker" in output, output)
        }
    }
}
