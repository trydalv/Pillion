package pilot

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import kotlinx.coroutines.*
import java.io.File
import java.net.InetSocketAddress
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger
import kotlin.system.exitProcess

private fun setting(name: String, default: String? = null) =
    System.getenv(name)?.takeIf { it.isNotBlank() } ?: requireNotNull(default) { "Set $name" }

fun main() {
    val root = File(setting("DATA", "/data"))
    val order = setting("ORDERING", "key")
    require(order in setOf("key", "partition", "none")) { "ORDERING must be key, partition or none" }
    val concurrency = setting("CONCURRENCY", "64").toInt()
    val schemas = Schemas(File(setting("SCHEMAS", "schemas")), setting("WRITER", "pilot"),
        setting("VERSIONS", "").split(',').filter { it.isNotBlank() }.map { it.trim().toInt() }.toSet())
    val pod = setting("HOSTNAME", "local")
    val client = when (val kind = setting("CLIENT", "pillion")) {
        "pillion" -> PillionClient(setting("MESSAGING_CATALOG"), setting("MESSAGING_DESTINATION", "outgoing"),
            setting("MESSAGING_SUBSCRIPTION", "incoming"), order, concurrency, schemas)
        "native" -> NativeClient(setting("TOPIC"), setting("GROUP"), order, concurrency, schemas,
            // For example 1=100001,2=100002: the version in the file name and the ID in the registry.
            setting("SCHEMA_IDS").split(',').associate { it.substringBefore('=').trim().toInt() to it.substringAfter('=').trim().toInt() },
            NativeClient.settings(setting("BROKER"), setting("CREDENTIALS", "").takeIf { it.isNotEmpty() }?.let(::File)))
        else -> error("CLIENT is $kind, but must be pillion or native")
    }
    val consumes = setting("CONSUME", "true").toBooleanStrict()
    val countOnly = setting("COUNT_ONLY", "false").toBooleanStrict()
    // A new comparison needs fresh groups and an isolated journal namespace.
    // Keep it stable across pod replacements within that comparison.
    val data = if (!countOnly) root else {
        val run = setting("COUNT_RUN")
        require(run.matches(Regex("[A-Za-z0-9_-]{1,64}"))) { "Invalid COUNT_RUN" }
        File(root, "comparison-$run")
    }
    val control = Control(data)
    val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    val drain = CompletableDeferred<Unit>()
    // A real topic is only read. Without a publisher, nothing here can write to it.
    val publisher = if (countOnly) null else Publisher(client, schemas, data, pod, order, scope)

    val server = HttpServer.create(InetSocketAddress(setting("PORT", "8080").toInt()), 0)
    server.executor = Executors.newFixedThreadPool(4) { Thread(it).apply { isDaemon = true } }
    fun route(path: String, method: String, answer: (Map<String, String>) -> String) = server.createContext(path) { call ->
        if (call.requestURI.path != path) return@createContext call.reply(404, "Unknown address\n")
        if (call.requestMethod != method) return@createContext call.reply(405, "Use $method\n")
        val query = call.requestURI.query.orEmpty().split('&').filter { '=' in it }
            .associate { it.substringBefore('=') to it.substringAfter('=') }
        try {
            call.reply(200, answer(query))
        } catch (e: IllegalArgumentException) {
            call.reply(400, "${e.message}\n")
        } catch (e: IllegalStateException) {
            call.reply(409, "${e.message}\n")
        } catch (e: Exception) {
            call.reply(500, "$e\n")
        }
    }
    route("/ready", "GET") {
        check(!consumes || client.ready()) { "The subscription is not open" }
        "ready\n"
    }
    route("/report", "GET") { query ->
        known(query, "run")
        // One at a time, because a long test needs much memory.
        synchronized(server) { if (countOnly) TopicReport(data).text() else RunReport(data, query["run"]).text() }
    }
    if (publisher != null) {
        route("/publish", "POST") { publisher.start(it) }
        route("/stop", "POST") { publisher.stop() }
        route("/handler", "POST") { query ->
            known(query, "delayMs", "fail", "reject")
            val new = Control.Orders(query["delayMs"]?.toLong() ?: 0, query["fail"]?.toInt() ?: -1, query["reject"]?.toInt() ?: -1)
            control.set(new)
            "$new\n"
        }
    }
    server.start()
    println("Started with ${client.name}, ordering $order, consuming $consumes")

    val subscription = if (!consumes) null else scope.async {
        val clock = if (countOnly) "" else System.getenv("PILOT_NODE")?.let { ".node-$it" }.orEmpty()
        val journal = Journal(data, "${if (countOnly) "seen" else "got"}-${client.name}.$pod.${micros()}$clock")
        journal.use { client.consume(drain, Handler(it, control, countOnly)) }
    }
    Runtime.getRuntime().addShutdownHook(Thread {
        println("Stopping")
        publisher?.stop()
        drain.complete(Unit)
        runBlocking { withTimeoutOrNull(30_000) { subscription?.join(); publisher?.join() } }
        println("Stopped")
    })
    runBlocking {
        if (subscription == null) awaitCancellation()
        // Crash early: a subscription that has failed ends the application, and Kubernetes restarts it.
        val failure = runCatching { subscription.await() }.exceptionOrNull()
        if (drain.isCompleted && failure == null) awaitCancellation()
        println("The subscription ended: $failure, cause: ${failure?.cause}")
    }
    exitProcess(1)
}

private fun HttpExchange.reply(status: Int, text: String) {
    val bytes = text.encodeToByteArray()
    sendResponseHeaders(status, bytes.size.toLong())
    responseBody.use { it.write(bytes) }
}

private fun known(query: Map<String, String>, vararg names: String) =
    require(query.keys.all { it in names }) { "Unknown setting. Use ${names.joinToString()}" }

class Publisher(
    private val client: Client, private val schemas: Schemas, private val data: File,
    private val pod: String, private val order: String, private val scope: CoroutineScope
) {
    private var job: Job? = null
    @Volatile private var stopping = false

    @Synchronized fun start(query: Map<String, String>): String {
        known(query, "count", "rate", "keys", "size", "version", "tombstones")
        check(job?.isActive != true) { "Already publishing. Use /stop first." }
        val count = (query["count"] ?: "1000").toInt() // 0 means until /stop
        val rate = (query["rate"] ?: "0").toDouble() // 0 means as fast as possible
        val keys = (query["keys"] ?: "1000").toInt()
        val size = (query["size"] ?: "200").toInt()
        val version = (query["version"] ?: "${schemas.latest}").toInt()
        val tombstones = (query["tombstones"] ?: "false").toBoolean()
        require(count >= 0 && rate >= 0 && keys > 0 && size >= 0) { "The numbers must not be negative" }
        require(version in schemas.byVersion) { "There is no schema version $version" }
        val run = java.lang.Long.toString(micros(), 36)
        stopping = false
        job = scope.launch {
            Journal(data, "sent-$run.$pod").use { journal -> publish(journal, run, count, rate, keys, size, version, tombstones) }
            println("Run $run has ended")
        }
        return "Run $run\n"
    }

    private suspend fun publish(
        journal: Journal, run: String, count: Int, rate: Double, keys: Int, size: Int, version: Int, tombstones: Boolean
    ) {
        val started = micros()
        journal.write("RUN", run, keys, client.name, order, if (tombstones) NO_VALUE else shape(version, size), count, started)
        val next = AtomicInteger()
        client.publish(version, {
            val number = next.getAndIncrement()
            if (stopping || count in 1..number) null
            else {
                // The time at which the event was due, so that waiting for the client counts too.
                val due = if (rate > 0) started + (number * 1e6 / rate).toLong() else 0
                if (due > 0) (due - micros()).let { if (it >= 1000) delay(it / 1000) }
                val at = if (due > 0) due else micros()
                journal.write("S", number, at)
                val id = TestId(run, number, keys)
                Sending(id, if (tombstones) null else PilotEvent.create(id, at, size, version))
            }
        }) { journal.write("R", it.number, it.outcome, it.reason, micros()) }
        journal.write("END", micros())
    }

    fun stop(): String {
        stopping = true
        return "Stopping\n"
    }

    suspend fun join() { job?.join() }
}
