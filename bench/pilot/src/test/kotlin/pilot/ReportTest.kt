package pilot

import org.apache.avro.SchemaBuilder
import org.apache.avro.generic.GenericData
import java.io.File
import kotlin.io.path.createTempDirectory
import kotlin.test.*

class ReportTest {
    private val directory: File = createTempDirectory().toFile()
    @AfterTest fun clean() { directory.deleteRecursively() }

    /** Ten events with two keys. All are confirmed, and both clients read them in order. */
    private data class Run(
        val id: String = "r", val order: String = "key", val shape: String = "1/200", val wanted: Int = 10,
        val ended: Boolean = true, val recorded: Boolean = true, val receipts: Map<Int, String> = emptyMap(), val extraReceipt: Int? = null,
        val native: List<Int> = all, val pillion: List<Int> = all, val partition: (Int) -> Int = { it % 2 },
        val seen: String = shape, val late: Int = 0, val end: String = ""
    )

    private fun write(run: Run, base: Int = 0) {
        if (run.recorded) Journal(directory, "sent-${run.id}.pod").use {
            it.write("RUN", run.id, 2, "pillion", run.order, run.shape, run.wanted, 1000)
            for (n in all) {
                it.write("S", n, 1000 + n)
                val (outcome, reason) = run.receipts.getOrDefault(n, "P ").let { text -> text.substringBefore(' ') to text.substringAfter(' ') }
                if (outcome != "none") it.write("R", n, outcome, reason, 2000 + n)
            }
            run.extraReceipt?.let { n -> it.write("R", n, "P", "", 2100) }
            if (run.ended) it.write("END", 3000)
        }
        for ((client, arrivals) in mapOf("native" to run.native, "pillion" to run.pillion)) {
            Journal(directory, "got-$client.pod.1").use {
                arrivals.forEachIndexed { i, n ->
                    // Only one event of one client is different, so the report has to look at every one.
                    val odd = client == "pillion" && n == 7
                    it.write(TestId(run.id, n, 2), 5000 + base + i, 1000 + n + if (odd) run.late else 0, if (odd) run.seen else run.shape,
                        if (client == "native") run.partition(n) else null, if (client == "native") base + n else null)
                }
            }
            File(directory, "got-$client.pod.1.log").appendText(run.end)
        }
    }

    private fun report(runs: List<Run>, only: String? = null): List<String> {
        clean()
        runs.forEachIndexed { i, run -> write(run, i * 100) }
        return RunReport(directory, only).text().trimEnd().lines()
    }

    private fun accepts(run: Run, vararg lines: String, result: String = "RESULT OK") = accepts(report(listOf(run)), *lines, result = result)
    private fun accepts(text: List<String>, vararg lines: String, result: String = "RESULT OK") {
        assertEquals(result, text.last(), text.joinToString("\n"))
        for (line in lines) assertTrue("  $line" in text, "No \"$line\" in\n${text.joinToString("\n")}")
    }

    private fun refuses(run: Run, vararg lines: String) = refuses(report(listOf(run)), *lines)
    private fun refuses(text: List<String>, vararg lines: String) {
        assertTrue(text.last().startsWith("RESULT CHECK"), text.joinToString("\n"))
        assertEquals(lines.toList(), text.filter { it.startsWith("! ") }.map { it.substring(2) }, text.joinToString("\n"))
    }

    @Test fun `B6 keys exercise all six partitions`() {
        val assignments = (0 until 15).map {
            val bytes = TestId("b6", it, 1000).key.encodeToByteArray()
            (org.apache.kafka.common.utils.Utils.murmur2(bytes) and Int.MAX_VALUE) % 6
        }
        assertEquals(14, assignments.indexOf(4))
        assertEquals((0 until 6).toSet(), assignments.toSet())
    }

    @Test fun `accepts a complete run`() = accepts(Run(order = "partition", end = "r/3/2\t9"),
        "Sent 10: 10 PUBLISHED, 0 REJECTED, 0 UNKNOWN, 0 without a receipt",
        "Reader native: 10 different events, 0 repeats", "Reader pillion: 10 different events, 0 repeats",
        "  Out of order within a partition: 0", "Keys in more than one partition: 0 of 2")

    @Test fun `finds a missing event`() = refuses(Run(pillion = all - 7), "  Confirmed but missing: 1 (7)", "Arrived at only one reader: 1 (7)")

    @Test fun `finds an event that both clients miss`() =
        refuses(Run(native = all - 7, pillion = all - 7), "  Confirmed but missing: 1 (7)", "  Confirmed but missing: 1 (7)")

    @Test fun `needs both clients`() {
        refuses(Run(native = emptyList()), "Reader native: nothing yet")
        refuses(Run(pillion = emptyList()), "Reader pillion: nothing yet")
        refuses(Run(native = emptyList(), pillion = emptyList()), "Reader native: nothing yet", "Reader pillion: nothing yet")
    }

    @Test fun `needs something to compare`() {
        refuses(report(emptyList()), "No runs yet.")
        refuses(report(listOf(Run()), only = "other"), "There is no run other.")
        refuses(Run(recorded = false), "Nobody wrote down what was sent. Were the files deleted before everything had arrived?")
        clean()
        Journal(directory, "sent-r.pod").use { it.write("RUN", "r", 2, "pillion", "key", "1/200", 0, 1000); it.write("END", 3000) }
        refuses(RunReport(directory).text().trimEnd().lines(),
            "It sent nothing.", "Kafka has not confirmed any event.", "Reader native: nothing yet", "Reader pillion: nothing yet")
    }

    @Test fun `says what Kafka never confirmed`() {
        val some = all - 4 - 6
        accepts(Run(receipts = mapOf(4 to "U TIMEOUT", 6 to "none"), native = some, pillion = some),
            "Sent 10: 8 PUBLISHED, 0 REJECTED, 1 UNKNOWN, 1 without a receipt", "UNKNOWN TIMEOUT: 1", "  UNKNOWN and arrived: 0 of 1",
            result = "RESULT OK, but Kafka never confirmed 2 of 10 events. Expect that only after an interruption.")
        // If one client got such an event, it is in Kafka, and the other one missed it.
        refuses(Run(receipts = mapOf(4 to "U TIMEOUT"), pillion = all - 4), "Arrived at only one reader: 1 (4)")
        refuses(Run(receipts = all.associateWith { "U TIMEOUT" }, native = some, pillion = some), "Kafka has not confirmed any event.")
    }

    @Test fun `accepts a rejected event only if it was too large`() {
        val rejected = all.associateWith { "X EVENT_TOO_LARGE" }
        val nobody = Run(shape = "2/1100000", receipts = rejected, native = emptyList(), pillion = emptyList())
        accepts(nobody, "REJECTED EVENT_TOO_LARGE: 10")
        accepts(Run(shape = "2/1000000"))
        refuses(nobody.copy(shape = "2/1000000"), "C7 requires every 1000000-byte event to be published.", "REJECTED EVENT_TOO_LARGE: 10")
        refuses(Run(shape = "2/1100000"), "Every oversized payload must be rejected.")
        refuses(Run(shape = "2/1000000", receipts = mapOf(0 to "U TIMEOUT")), "C7 requires every 1000000-byte event to be published.")
        refuses(nobody.copy(shape = "2/200"), "REJECTED EVENT_TOO_LARGE: 10")
        refuses(nobody.copy(receipts = all.associateWith { "X UNKNOWN_TOPIC" }), "REJECTED UNKNOWN_TOPIC: 10")
        refuses(Run(shape = "2/1100000", receipts = mapOf(5 to "X EVENT_TOO_LARGE")), "Every oversized payload must be rejected.", "  REJECTED but arrived: 1 (5)", "  REJECTED but arrived: 1 (5)")
    }

    @Test fun `notices a run that is not complete`() {
        refuses(Run(ended = false), "This run has not ended. It still publishes, or its pod was killed.")
        refuses(Run(wanted = 11), "It was stopped before it had sent all 11 events.")
        accepts(Run(wanted = 0)) // until somebody stops it
    }

    @Test fun `notices receipts that do not fit`() {
        refuses(Run(extraReceipt = 3), "Receipts that came twice or fit no event: 1 (3)")
        refuses(Run(extraReceipt = 10), "Receipts that came twice or fit no event: 1 (10)", "  Confirmed but missing: 1 (10)", "  Confirmed but missing: 1 (10)")
    }

    @Test fun `judges the order that the run asked for`() {
        val keys = listOf(0, 1, 4, 3, 2, 5, 6, 7, 8, 9)
        refuses(Run(pillion = keys), "  Out of order within a key: 1 (4)")
        accepts(Run(pillion = keys, order = "none"), "  Out of order within a key: 1 (4)")
        val partition = Run(pillion = listOf(1, 0) + (2 until 10), partition = { 0 })
        accepts(partition)
        refuses(partition.copy(order = "partition"), "  Out of order within a partition: 1 (1)")
        // Both kinds fit into one report.
        accepts(report(listOf(partition, Run(id = "s", order = "partition", partition = { 0 }))))
        refuses(report(listOf(Run(), Run(id = "s", pillion = keys))), "  Out of order within a key: 1 (4)")
        accepts(report(listOf(Run(), Run(id = "s", pillion = keys)), only = "r"))
    }

    @Test fun `compares offsets for overlapping runs across publishers`() {
        fun compare(order: String, sequence: String, keys: Int = 1, split: Boolean = false, tie: Boolean = false): String {
            clean()
            for (run in listOf("A", "B")) Journal(directory, "sent-$run.pod").use {
                it.write("RUN", run, keys, if (run == "A") "native" else "pillion", order, "1/200", 2, 1000)
                for (n in 0..1) {
                    it.write("S", n, 1000 + n)
                    it.write("R", n, "P", "", 2000 + n)
                }
                it.write("END", 3000)
            }
            for (reader in listOf("native", "pillion")) {
                val native = reader == "native"
                val events = if (native) "A0 A1 B0 B1" else sequence
                events.split(" ").forEachIndexed { i, event ->
                    val n = event.last().digitToInt()
                    val node = if (split && i > 1) "other" else "first"
                    Journal(directory, "got-$reader.$node.1.node-$node").use {
                        val time = if (!native && tie && i == 2) 5001 else 5000 + i
                        it.write(TestId(event.take(1), n, keys), time, 1000 + n, "1/200",
                            if (native) 0 else null, if (native) 100 + i else null)
                    }
                }
            }
            return RunReport(directory).text()
        }
        assertTrue(compare("key", "A0 A1 B0 B1 A0").contains("RESULT OK"))
        assertTrue(compare("key", "A0 B0 A1 B1").contains("RESULT CHECK"))
        assertTrue(compare("none", "A0 B0 A1 B1").contains("RESULT OK"))
        assertTrue(compare("key", "A0 B0 A1 B1", keys = 2).contains("RESULT OK"))
        assertTrue(compare("partition", "A0 B0 A1 B1", keys = 2).contains("RESULT CHECK"))
        assertTrue(compare("key", "A0 A1 B0 B1", split = true).contains("inconclusive"))
        assertTrue(compare("key", "A0 A1 B0 B1", tie = true).contains("inconclusive"))
    }

    @Test fun `repeats are counted and do not change the order`() =
        accepts(Run(pillion = all + listOf(2, 4)), "Reader pillion: 10 different events, 2 repeats")

    @Test fun `finds wrong contents`() {
        for (seen in listOf("damaged", "wrong key", "null", "2/200", "1/199")) refuses(Run(seen = seen), "  Wrong contents: 1 (7)")
        refuses(Run(late = 1), "  Wrong contents: 1 (7)")
        refuses(Run(shape = "null", seen = "1/200"), "  Wrong contents: 1 (7)")
        accepts(Run(shape = "null"))
    }

    @Test fun `finds a key in two partitions`() = refuses(Run(partition = { it % 3 }), "Keys in more than one partition: 2 of 2")

    @Test fun `a reader notices what is wrong with an event`() {
        val id = TestId("r", 7, 3)
        val key = "key-1".encodeToByteArray()
        fun seen(key: ByteArray?, value: PilotEvent?, version: Int?): String {
            clean()
            Journal(directory, "got").use { kotlinx.coroutines.runBlocking { Handler(it, Control(directory), false).test(id, key, value, version) } }
            return File(directory, "got.log").readText().split('\t')[3]
        }
        for (version in 1..2) assertEquals("$version/300", seen(key, PilotEvent.create(id, 99, 300, version), version))
        assertEquals("null", seen(key, null, null))
        assertEquals("damaged", seen(key, PilotEvent.create(id, 99, 300, 2).copy(ratio = 2.0), 2))
        assertEquals("damaged", seen(key, PilotEvent.create(id.copy(number = 8), 99, 300, 2), 2))
        assertEquals("damaged", seen(key, PilotEvent.create(id, 99, 300, 2), 1))
        assertEquals("wrong key", seen("key-2".encodeToByteArray(), PilotEvent.create(id, 99, 300, 2), 2))
        assertEquals("wrong key", seen(null, null, null))
        assertEquals(id, TestId.parse(id.toString()))
    }

    /** The name and the fingerprint of every event that a client read, and how long ago. */
    private fun topic(native: List<Pair<String, Int>>, pillion: List<Pair<String, Int>>, seconds: Int = 1): List<String> {
        clean()
        val now = 100_000_000L
        for ((name, events) in mapOf("native.b.1" to native.take(1), "native.a.2" to native.drop(1), "pillion.a.1" to pillion)) {
            Journal(directory, "seen-$name").use {
                for ((index, entry) in events.withIndex()) {
                    val (event, print) = entry
                    val at = now - seconds * 1_000_000
                    if (event == "END") it.write(event, "0=10")
                    else if (name.startsWith("native")) it.write(event, "%016x".format(print), at, 0, index + if (name == "native.a.2") 1 else 0)
                    else it.write(event, "%016x".format(print), at)
                }
            }
        }
        return TopicReport(directory, now).text().trimEnd().lines()
    }

    @Test fun `compares a real topic`() {
        val events = listOf("0/1" to 1, "0/2" to -2, "ab12" to 3)
        val native = events + end
        accepts(topic(native, events + events.first()), "Reader native: 3 different events, 0 repeats", "Reader pillion: 3 different events, 1 repeats")
        refuses(topic(events, events), "The native client has not reached the end of the topic.")
        refuses(topic(native, events.drop(1)), "Read by only one of them: 1")
        refuses(topic(native, events.dropLast(1)), "Read by only one of them: 1")
        refuses(topic(native, events.drop(1) + ("0/1" to 4)), "Different contents: 1")
        // The right copy does not hide the wrong one, and the order of two copies does not matter.
        refuses(topic(native, listOf("0/1" to 4) + events), "Different contents: 1")
        accepts(topic(listOf("0/1" to 4) + native, listOf("0/1" to 4) + events))
        refuses(topic(native, emptyList()), "Reader pillion: 0 different events, 0 repeats", "Read by only one of them: 3")
        refuses(topic(listOf(end), emptyList()), "Reader native: 0 different events, 0 repeats",
            "Reader pillion: 0 different events, 0 repeats", "The native client has not reached the end of the topic.")
    }

    @Test fun `gives new events ten seconds to reach both clients`() {
        val old = listOf("0/1" to 1, "0/2" to 2)
        val new = "0/3" to 3
        val result = "RESULT OK, but only one of them has read 1 of the newest events so far. Ask again."
        accepts(topic(old + end + new, old, seconds = 9), result = result)
        accepts(topic(old + end, old + new, seconds = 9), result = result)
        refuses(topic(old + end + new, old, seconds = 10), "Read by only one of them: 1")
        refuses(topic(old + end, old + new, seconds = 10), "Read by only one of them: 1")
    }

    @Test fun `saves no contents of a real topic`() {
        val schema = SchemaBuilder.record("Person").fields().requiredString("name").endRecord()
        fun lines(vararg events: Triple<String, ByteArray?, String?>): List<String> {
            clean()
            Journal(directory, "seen").use { journal ->
                val handler = Handler(journal, Control(directory), true)
                for ((id, key, name) in events)
                    handler.count("crm", id, key, name?.let { GenericData.Record(schema).apply { put("name", it) } })
                repeat(2) { handler.caughtUp("0=1") }
            }
            return File(directory, "seen.log").readLines()
        }
        val text = lines(Triple("kari@example.com", "kari".encodeToByteArray(), "Kari Nordmann"))
        assertEquals(2, text.size)
        assertTrue(text[0].matches(Regex("[0-9a-f]{16}\t[0-9a-f]{16}\t[0-9]+")), text[0])
        assertEquals("END\t0=1", text[1])
        // Nothing, an empty key and the byte zero are three different things.
        val different = lines(Triple("1", null, null), Triple("1", byteArrayOf(), null), Triple("1", byteArrayOf(0), null),
            Triple("1", null, ""), Triple("1", byteArrayOf(), ""))
        assertEquals(6, different.map { it.split('\t').take(2) }.toSet().size)
    }

    @Test fun `current full assignment and distinct positions are separate from identity parity`() {
        val one = "a" to 1
        accepts(topic(listOf(one, one, end), listOf(one)), "Native distinct physical positions: 2",
            "Reader native delivery attempts: 2", "Reader native: 1 different events, 1 repeats")
        val latest = "seen-native.new.3"
        fun reportNow() = TopicReport(directory, 100_000_000L).text().trimEnd().lines()
        Journal(directory, latest).use { journal ->
            refuses(reportNow(), "The native client has not reached the end of the topic.")
            val handler = Handler(journal, Control(directory), true)
            handler.caughtUp("0=2")
            accepts(reportNow(), "Native end offsets (exclusive): 0=2")
            handler.caughtUp(null)
            refuses(reportNow(), "The native client has not reached the end of the topic.")
        }
    }

    @Test fun `never journal caller IDs even when their source is kafka`() {
        val topic = "ab000000000000000000000000000001"
        fun record() = org.apache.kafka.clients.consumer.ConsumerRecord("events", 0, 7L, byteArrayOf(), byteArrayOf())
        val generated = NativeClient.identity(record(), topic)
        assertEquals("kafka" to "$topic/0/7", generated)
        Journal(directory, "seen").use { journal ->
            val handler = Handler(journal, Control(directory), true)
            for (id in listOf("customer-12345", "team/customer-12345", generated.second)) {
                val event = record()
                event.headers().add("sidecar.event-id", id.encodeToByteArray())
                assertFailsWith<IllegalStateException> { NativeClient.identity(event, topic) }
                event.headers().add("sidecar.source", "kafka".encodeToByteArray())
                val identity = NativeClient.identity(event, topic)
                assertEquals("kafka" to id, identity)
                handler.count(identity.first, identity.second, null, null)
                event.headers().add("sidecar.source", "kafka".encodeToByteArray())
                assertFailsWith<IllegalStateException> { NativeClient.identity(event, topic) }
            }
        }
        val body = File(directory, "seen.log").readText()
        assertFalse("customer" in body || topic in body || "/" in body)
        assertContains(body, Handler.name("kafka", generated.second))
    }

    @Test fun `does not read files of another version`() {
        for ((name, line) in mapOf("sent-r.pod" to "RUN\tr\t2\tpillion\t1000", "seen-native.pod.1" to "0/1\tab")) {
            clean()
            Journal(directory, name).use { it.write(line) }
            val report = if (name.startsWith("sent")) RunReport(directory) else TopicReport(directory)
            assertContains(assertFailsWith<IllegalStateException> { report.text() }.message!!, "Delete the files")
        }
    }

    private companion object {
        val all = (0 until 10).toList()
        val end = "END" to 0
    }
}
