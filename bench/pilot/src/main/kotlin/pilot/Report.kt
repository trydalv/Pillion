package pilot

import java.io.File
import java.util.BitSet
import java.util.Locale
import kotlin.math.ceil

/** Compares the journals. RESULT OK needs a complete test, so that half of one never passes. */
abstract class Report(private val directory: File) {
    private val out = StringBuilder()
    /** False if something is wrong or still missing. */
    var passed = true
        private set
    protected var reservation = ""

    protected abstract fun compare()

    fun text(): String {
        compare()
        out.appendLine(if (passed) "RESULT OK$reservation"
            else "RESULT CHECK: see the lines that start with \"!\". Events can also still be on their way.")
        return out.toString()
    }

    protected fun heading(text: String) { out.appendLine(text) }
    protected fun line(text: String, good: Boolean = true) {
        out.appendLine((if (good) "  " else "! ") + text)
        if (!good) passed = false
    }

    protected fun journals(kind: String) = directory.listFiles { f -> f.name.startsWith("$kind-") && f.name.endsWith(".log") }
        .orEmpty().sortedBy { it.name }
    /** The run for sent-RUN.POD.log, and the client for the others. */
    protected fun subject(file: File) = file.name.substringAfter('-').substringBefore('.')
    protected fun sameVersion(file: File, good: Boolean) =
        check(good) { "${file.name} is from another version of this application. Delete the files and start again." }
}

/** The events that the test application published itself, in one run or in all of them. */
class RunReport(directory: File, private val only: String? = null) : Report(directory) {
    private class Run(val id: String, val keys: Int, val client: String?, val order: String, val shape: String, val wanted: Int) {
        val sentAt = Column()
        val sent = BitSet()
        val confirmed = BitSet()
        val rejected = BitSet()
        val unknown = BitSet()
        val reasons = sortedMapOf<String, Int>()
        val oddReceipts = BitSet()
        var lastReceipt = 0L
        var ended = false
        val readers = listOf("native", "pillion").associateWith { Reader() }
    }

    private class Reader {
        val arrived = BitSet()
        val firstAt = Column()
        val wrong = BitSet()
        val place = Column() // Partition and offset in one number. Only the native client knows them.
        var repeats = 0
    }

    private val runs = linkedMapOf<String, Run>()

    private fun load() {
        for (file in journals("sent")) {
            if (only != null && subject(file) != only) continue
            lateinit var run: Run
            Journal.read(file) { line ->
                when (line[0]) {
                    "RUN" -> {
                        sameVersion(file, line.size == 8)
                        run = Run(line[1], line[2].toInt(), line[3], line[4], line[5], line[6].toInt()).also { runs[it.id] = it }
                    }
                    "S" -> {
                        run.sent.set(line[1].toInt())
                        run.sentAt[line[1].toInt()] = line[2].toLong()
                    }
                    "R" -> {
                        val number = line[1].toInt()
                        if (!run.sent[number] || run.confirmed[number] || run.rejected[number] || run.unknown[number]) run.oddReceipts.set(number)
                        when (line[2]) { "P" -> run.confirmed; "X" -> run.rejected; else -> run.unknown }.set(number)
                        if (line[2] != "P") run.reasons.merge("${if (line[2] == "X") "REJECTED" else "UNKNOWN"} ${line[3]}", 1, Int::plus)
                        run.lastReceipt = line[4].toLong()
                    }
                    "END" -> run.ended = true
                }
            }
        }
        for (file in journals("got")) {
            val client = subject(file)
            Journal.read(file) { line ->
                val id = TestId.parse(line[0])
                if (only != null && id.run != only) return@read
                val run = runs.getOrPut(id.run) { Run(id.run, id.keys, null, "unknown", "", 0) }
                val reader = run.readers.getValue(client)
                val number = id.number
                val at = line[1].toLong()
                if (reader.arrived[number]) reader.repeats++
                if (!reader.arrived[number] || at < reader.firstAt[number]) reader.firstAt[number] = at
                reader.arrived.set(number)
                val intact = run.sent[number] && id.keys == run.keys && line[3] == run.shape &&
                    (line[3] == NO_VALUE || line[2].toLong() == run.sentAt[number])
                if (!intact) reader.wrong.set(number)
                if (line[4] != "-") reader.place[number] = (line[4].toLong() shl 48) + line[5].toLong()
            }
        }
    }

    override fun compare() {
        load()
        if (runs.isEmpty()) line(if (only == null) "No runs yet." else "There is no run $only.", false)
        runs.values.forEach(::describe)
        val partitions = HashMap<Int, MutableSet<Long>>()
        for (run in runs.values) run.readers.getValue("native").let { native ->
            native.arrived.stream().forEach { partitions.getOrPut(it % run.keys) { HashSet() }.add(native.place[it] shr 48) }
        }
        val split = partitions.values.count { it.size > 1 }
        if (partitions.isNotEmpty()) line("Keys in more than one partition: $split of ${partitions.size}", split == 0)
        val unconfirmed = runs.values.sumOf { (it.sent - it.confirmed - it.rejected).cardinality() }
        if (unconfirmed > 0) reservation = ", but Kafka never confirmed $unconfirmed of ${runs.values.sumOf { it.sent.cardinality() }} events. " +
            "Expect that only after an interruption."
    }

    private fun describe(run: Run) {
        heading("Run ${run.id}, published with ${run.client ?: "an unknown client"}, ${run.keys} keys, order ${run.order}")
        if (run.client == null) return line("Nobody wrote down what was sent. Were the files deleted before everything had arrived?", false)
        val sent = run.sent.cardinality()
        val open = run.sent - run.confirmed - run.rejected - run.unknown
        line("Sent $sent: ${run.confirmed.cardinality()} PUBLISHED, ${run.rejected.cardinality()} REJECTED, " +
            "${run.unknown.cardinality()} UNKNOWN, ${open.cardinality()} without a receipt")
        // The limit is 1 MiB. Nothing else here may be rejected.
        val large = (run.shape.substringAfter('/').toIntOrNull() ?: 0) >= 1_000_000
        for ((reason, count) in run.reasons) line("$reason: $count", reason.startsWith("UNKNOWN") || large && reason == "REJECTED EVENT_TOO_LARGE")
        if (!run.oddReceipts.isEmpty) show("Receipts that came twice or fit no event", run.oddReceipts)
        if (!run.ended) line("This run has not ended. It still publishes, or its pod was killed.", false)
        else if (sent == 0) line("It sent nothing.", false)
        else if (sent < run.wanted) line("It was stopped before it had sent all ${run.wanted} events.", false)
        val (native, pillion) = run.readers.values.toList()
        if (sent > 0 && run.rejected == run.sent && native.arrived.isEmpty && pillion.arrived.isEmpty) return
        if (run.confirmed.isEmpty) line("Kafka has not confirmed any event.", false)
        rate(run.confirmed.cardinality(), run.lastReceipt - run.sentAt[0])?.let { line("Rate: $it") }
        for ((name, reader) in run.readers) describe(run, name, reader, native.place)
        if (!native.arrived.isEmpty && !pillion.arrived.isEmpty) show("Arrived at only one reader", native.arrived xor pillion.arrived)
    }

    private fun describe(run: Run, name: String, reader: Reader, place: Column) {
        if (reader.arrived.isEmpty) return line("Reader $name: nothing yet", false)
        line("Reader $name: ${reader.arrived.cardinality()} different events, ${reader.repeats} repeats")
        show("  Confirmed but missing", run.confirmed - reader.arrived)
        if (!run.rejected.isEmpty) show("  REJECTED but arrived", run.rejected and reader.arrived)
        if (!run.unknown.isEmpty) line("  UNKNOWN and arrived: ${(run.unknown and reader.arrived).cardinality()} of ${run.unknown.cardinality()}")
        show("  Wrong contents", reader.wrong)
        val numbers = reader.arrived.stream().toArray()
        show("  Out of order within a key", early(reader, numbers.asList()) { it % run.keys }, allowed = run.order == "none")
        if (run.order == "partition") {
            val placed = numbers.filter { place[it] >= 0 }.sortedBy { place[it] }
            show("  Out of order within a partition", early(reader, placed) { (place[it] shr 48).toInt() })
        }
        val times = LongArray(numbers.size) { reader.firstAt[numbers[it]] }
        val waits = LongArray(numbers.size) { times[it] - run.sentAt[numbers[it]] }.apply { sort() }
        fun wait(share: Double) = "%.1f ms".format(Locale.ROOT, waits[(ceil(waits.size * share).toInt() - 1).coerceAtLeast(0)] / 1000.0)
        line("  From publishing to processed: typical ${wait(0.5)}, 99% ${wait(0.99)}, longest ${wait(1.0)}")
        rate(numbers.size, times.max() - times.min())?.let { line("  Rate: $it") }
    }

    /** Events that arrived before an earlier one of the same group. The [events] are in the right order. */
    private fun early(reader: Reader, events: List<Int>, group: (Int) -> Int) = BitSet().apply {
        val latest = Column()
        for (number in events) {
            val at = reader.firstAt[number]
            if (at < latest[group(number)]) set(number) else latest[group(number)] = at
        }
    }

    private fun rate(events: Int, micros: Long) = if (events < 2 || micros <= 0) null
        else "${(events * 1e6 / micros).toInt()} events per second over ${"%.1f".format(Locale.ROOT, micros / 1e6)} s"

    private fun show(what: String, events: BitSet, allowed: Boolean = false) {
        val some = events.stream().limit(5).toArray().joinToString()
        line("$what: ${events.cardinality()}" + if (events.isEmpty) "" else " ($some${if (events.cardinality() > 5) ", …" else ""})", allowed || events.isEmpty)
    }

    private operator fun BitSet.minus(other: BitSet) = (clone() as BitSet).apply { andNot(other) }
    private infix fun BitSet.and(other: BitSet) = (clone() as BitSet).apply { this.and(other) }
    private infix fun BitSet.xor(other: BitSet) = (clone() as BitSet).apply { this.xor(other) }

    /** A number for each event, or -1. Millions of them fit into the memory of the pod. */
    private class Column {
        private var values = LongArray(0)
        operator fun get(index: Int) = if (index < values.size) values[index] else -1
        operator fun set(index: Int, value: Long) {
            val size = values.size
            if (index >= size) values = values.copyOf(maxOf(1000, index + 1, size + size / 2)).also { it.fill(-1, size) }
            values[index] = value
        }
    }
}

/** A real topic. It compares the fingerprints that both clients saved for each event. */
class TopicReport(directory: File, private val now: Long = micros()) : Report(directory) {
    /**
     * What each of the two clients saw. Copies of an event have the same fingerprint, so a second
     * one means that they differ. [newSince] is 0 for what the topic held before, which both must have read.
     */
    private class Event(val newSince: Long) { val prints = Array(2) { LongArray(0) } }

    override fun compare() {
        val events = HashMap<String, Event>()
        var atEnd = false
        for ((client, name) in listOf("native", "pillion").withIndex()) {
            var different = 0
            var repeats = 0
            for (file in journals("seen").filter { subject(it) == name }) {
                var backlog = name == "native" // until this client has reached the end
                Journal.read(file) { line ->
                    if (line[0] == Handler.END) {
                        backlog = false
                        atEnd = true
                        return@read
                    }
                    sameVersion(file, line.size == 3)
                    val prints = events.getOrPut(line[0]) { Event(if (backlog) 0 else line[2].toLong()) }.prints
                    val print = java.lang.Long.parseUnsignedLong(line[1], 16)
                    if (prints[client].isEmpty()) different++
                    if (print in prints[client]) repeats++
                    else prints[client] = (prints[client] + print).apply { sort() }
                }
            }
            line("Reader $name: $different different events, $repeats repeats", different > 0)
        }
        val (one, both) = events.entries.partition { (_, event) -> event.prints.any { it.isEmpty() } }
        show("Different contents", both.filter { (_, event) -> !event.prints[0].contentEquals(event.prints[1]) })
        // While new events arrive, one of them is always a little ahead.
        val (new, missing) = one.partition { (_, event) -> now - event.newSince < 10_000_000 }
        show("Read by only one of them", missing)
        if (new.isNotEmpty()) reservation = ", but only one of them has read ${new.size} of the newest events so far. Ask again."
        line("The native client has ${if (atEnd) "" else "not "}reached the end of the topic.", atEnd)
    }

    /** Names places such as 3/41, for partition 3 and offset 41. Nothing else says anything to the reader. */
    private fun show(what: String, events: List<Map.Entry<String, *>>) {
        val some = events.asSequence().map { it.key }.filter { '/' in it }.take(5).joinToString()
        line("$what: ${events.size}" + if (some.isEmpty()) "" else ", such as $some", events.isEmpty())
    }
}
