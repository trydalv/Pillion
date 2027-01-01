package pilot

import java.io.File
import kotlin.math.ceil

/** Compares what was published with what arrived. It reads only the journals. */
class Report(private val directory: File, private val order: String = "key") {
    private class Run(val id: String, val keys: Int, val client: String) {
        var sent = 0
        var started = Long.MAX_VALUE
        var ended = 0L
        val outcome = HashMap<Int, Char>()
        val reasons = sortedMapOf<String, Int>()
        val readers = sortedMapOf<String, Reader>()
    }

    private class Reader {
        class First(val at: Long, val latency: Long)
        val first = HashMap<Int, First>()
        val place = HashMap<Int, Pair<Int, Long>>()
        var repeats = 0
        var damaged = 0
    }

    private val runs = linkedMapOf<String, Run>()

    private fun files(prefix: String) = directory.listFiles { f -> f.name.startsWith(prefix) && f.name.endsWith(".log") }
        .orEmpty().sortedBy { it.name }

    private fun load() {
        for (file in files("sent-")) {
            var run: Run? = null
            Journal.read(file) { line ->
                if (line[0] == "RUN") run = Run(line[1], line[2].toInt(), line[3]).also { runs[it.id] = it }
                val current = run ?: return@read
                val at = line.last().toLong()
                if (line[0] == "S") {
                    current.sent++
                    current.started = minOf(current.started, at)
                }
                if (line[0] == "R") {
                    current.ended = maxOf(current.ended, at)
                    current.outcome[line[1].toInt()] = line[2][0]
                    if (line[3].isNotEmpty() && line[3] != "-") current.reasons.merge("${line[2]} ${line[3]}", 1, Int::plus)
                }
            }
        }
        for (file in files("got-")) {
            val label = file.name.removePrefix("got-").substringBefore('.')
            Journal.read(file) { line ->
                val id = TestId.parse(line[0])
                val run = runs.getOrPut(id.run) { Run(id.run, id.keys, "unknown") }
                val reader = run.readers.getOrPut(label) { Reader() }
                val at = line[1].toLong()
                val sent = line[2].toLong()
                val known = reader.first[id.number]
                if (known != null) reader.repeats++
                if (known == null || at < known.at) reader.first[id.number] = Reader.First(at, if (sent > 0) at - sent else -1)
                if (line[3] != "ok") reader.damaged++
                if (line[4] != "-") reader.place[id.number] = line[4].toInt() to line[5].toLong()
            }
        }
    }

    /** Events that a reader got before an earlier one of the same group. */
    private fun misplaced(reader: Reader, rank: (Int) -> Long, group: (Int) -> Int?): Int {
        val highest = HashMap<Int, Long>()
        var wrong = 0
        for ((number, _) in reader.first.entries.sortedBy { it.value.at }) {
            val g = group(number) ?: continue
            if (rank(number) < (highest[g] ?: -1)) wrong++ else highest[g] = rank(number)
        }
        return wrong
    }

    private fun List<Long>.at(share: Double) = this[(ceil(size * share).toInt() - 1).coerceIn(indices)] / 1000.0
    private fun ms(value: Double) = "%.1f ms".format(java.util.Locale.ROOT, value)

    /** True if nothing is wrong. Repeats and unknown receipts are allowed. */
    var passed = true
        private set

    fun text(): String = buildString {
        load()
        if (runs.isEmpty() && files("seen-").isEmpty()) {
            appendLine("No runs yet.")
            passed = false
        }
        val partitionOfKey = HashMap<Int, MutableSet<Int>>()
        for (run in runs.values) {
            val confirmed = run.outcome.filterValues { it == 'P' }.keys
            val rejected = run.outcome.filterValues { it == 'X' }.keys
            val unknown = run.outcome.filterValues { it == 'U' }.keys
            appendLine("Run ${run.id}, published with ${run.client}, ${run.keys} keys")
            if (run.sent > 0) {
                val seconds = (run.ended - run.started) / 1e6
                appendLine("  Sent ${run.sent}: ${confirmed.size} PUBLISHED, ${rejected.size} REJECTED, " +
                    "${unknown.size} UNKNOWN, ${run.sent - run.outcome.size} without a receipt")
                if (seconds > 0) appendLine("  Rate: ${(run.outcome.size / seconds).toInt()} events per second")
                for ((reason, count) in run.reasons) appendLine("  $reason: $count")
            }
            val places = run.readers.values.map { it.place }.firstOrNull { it.isNotEmpty() }.orEmpty()
            for ((number, place) in places) partitionOfKey.getOrPut(number % run.keys) { sortedSetOf() }.add(place.first)
            for ((label, reader) in run.readers) {
                val missing = confirmed.count { it !in reader.first }
                val impossible = rejected.count { it in reader.first }
                val byKey = misplaced(reader, { it.toLong() }, { it % run.keys })
                val byPartition = misplaced(reader, { places[it]?.second ?: -1 }, { places[it]?.first })
                val times = reader.first.values.map { it.latency }.filter { it >= 0 }.sorted()
                val span = reader.first.values.let { all -> (all.maxOf { it.at } - all.minOf { it.at }) / 1e6 }
                appendLine("  Reader $label: ${reader.first.size} different events, ${reader.repeats} repeats")
                appendLine("    Confirmed but missing: $missing")
                appendLine("    Out of order within a key: $byKey")
                if (order == "partition") appendLine("    Out of order within a partition: " +
                    if (places.isEmpty()) "not checked, because no native reader has read this run" else "$byPartition")
                appendLine("    Wrong contents: ${reader.damaged}")
                if (impossible > 0) appendLine("    REJECTED but arrived: $impossible")
                if (unknown.isNotEmpty()) appendLine("    UNKNOWN and arrived: ${unknown.count { it in reader.first }} of ${unknown.size}")
                if (times.isNotEmpty()) appendLine("    From publishing to processed: typical ${ms(times.at(0.5))}, " +
                    "99% ${ms(times.at(0.99))}, longest ${ms(times.last() / 1000.0)}")
                if (span > 0) appendLine("    Rate: ${(reader.first.size / span).toInt()} events per second over ${"%.1f".format(java.util.Locale.ROOT, span)} s")
                if (missing > 0 || impossible > 0 || reader.damaged > 0) passed = false
                if (order != "none" && byKey > 0 || order == "partition" && byPartition > 0) passed = false
            }
            if (confirmed.isEmpty() && run.sent > rejected.size) {
                appendLine("  Kafka has not confirmed any event.")
                passed = false
            }
            if (confirmed.isNotEmpty() && run.readers.isEmpty()) {
                appendLine("  Nobody has read this run yet.")
                passed = false
            }
        }
        val split = partitionOfKey.filterValues { it.size > 1 }
        if (partitionOfKey.isNotEmpty()) appendLine("Keys in more than one partition: ${split.size} of ${partitionOfKey.size}")
        if (split.isNotEmpty()) passed = false
        appendTopics()
        appendLine(if (passed) "RESULT OK" else "RESULT CHECK: see the lines above. Events can also still be on their way.")
    }

    /** A real topic: compares fingerprints of the contents by partition and offset. */
    private fun StringBuilder.appendTopics() {
        val readers = sortedMapOf<String, HashMap<String, String>>()
        for (file in files("seen-")) Journal.read(file) { line ->
            readers.getOrPut(file.name.removePrefix("seen-").substringBefore('.')) { HashMap() }[line[0]] = line[1]
        }
        for ((label, seen) in readers) appendLine("Topic read by $label: ${seen.size} different events")
        if (readers.size < 2) return
        val (a, b) = readers.values.toList()
        val both = a.keys.filter { it in b }
        val different = both.count { a[it] != b[it] }
        appendLine("  Read by both: ${both.size}. Different contents: $different. Only one reader: ${a.size + b.size - 2 * both.size}")
        if (different > 0 || a.size != both.size || b.size != both.size) passed = false
    }
}
