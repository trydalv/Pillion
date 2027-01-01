package pilot

import java.io.File
import kotlin.io.path.createTempDirectory
import kotlin.test.*

class ReportTest {
    private val directory: File = createTempDirectory().toFile()
    @AfterTest fun clean() { directory.deleteRecursively() }

    /** Ten events with two keys. Each has a receipt and arrives in order. */
    private fun write(
        outcomes: Map<Int, Char> = emptyMap(), arrivals: List<Int> = (0 until 10).toList(),
        state: String = "ok", partition: (Int) -> Int = { it % 2 }, half: String = ""
    ) {
        Journal(directory, "sent-r.pod").use {
            it.write("RUN", "r", 2, "pillion", 1000)
            for (n in 0 until 10) {
                it.write("S", n, 1000 + n)
                outcomes.getOrDefault(n, 'P').let { o -> if (o != '-') it.write("R", n, o, if (o == 'P') "" else "WHY", 2000 + n) }
            }
        }
        Journal(directory, "got-pillion.pod.1").use {
            arrivals.forEachIndexed { i, n -> it.write(TestId("r", n, 2), 5000 + i, 1000 + n, state, partition(n), n) }
        }
        File(directory, "got-pillion.pod.1.log").appendText(half)
    }

    private fun check(order: String = "key") = Report(directory, order).let { it.text() to it.passed }
    private fun assertLine(text: String, line: String) = assertTrue(text.lines().any { it.trim() == line }, "No \"$line\" in\n$text")

    @Test fun `accepts a correct run`() {
        write(half = "r/3/2\t9")
        val (text, passed) = check("partition")
        assertTrue(passed, text)
        assertLine(text, "Sent 10: 10 PUBLISHED, 0 REJECTED, 0 UNKNOWN, 0 without a receipt")
        assertLine(text, "Reader pillion: 10 different events, 0 repeats")
        assertLine(text, "RESULT OK")
    }

    @Test fun `finds a missing event`() {
        write(arrivals = (0 until 10) - 7)
        val (text, passed) = check()
        assertFalse(passed)
        assertLine(text, "Confirmed but missing: 1")
    }

    @Test fun `does not miss what Kafka never confirmed`() {
        write(outcomes = mapOf(4 to 'U', 5 to 'X', 6 to '-'), arrivals = (0 until 10) - 4 - 5 - 6)
        val (text, passed) = check()
        assertTrue(passed, text)
        assertLine(text, "Sent 10: 7 PUBLISHED, 1 REJECTED, 1 UNKNOWN, 1 without a receipt")
    }

    @Test fun `is not satisfied when nothing was confirmed or nothing was read`() {
        assertFalse(check().second)
        write(outcomes = (0 until 10).associateWith { 'U' }, arrivals = emptyList())
        assertFalse(check().second)
        clean(); directory.mkdirs()
        write(arrivals = emptyList())
        assertFalse(check().second)
    }

    @Test fun `finds a rejected event that arrived`() {
        write(outcomes = mapOf(5 to 'X'))
        assertFalse(check().second)
    }

    @Test fun `finds a wrong order, and allows it without order`() {
        write(arrivals = listOf(0, 1, 4, 3, 2, 5, 6, 7, 8, 9))
        val (text, passed) = check()
        assertFalse(passed)
        assertLine(text, "Out of order within a key: 1")
        assertTrue(check("none").second)
    }

    @Test fun `finds keys out of order within a partition only for strict order`() {
        write(arrivals = listOf(1, 0, 2, 3, 4, 5, 6, 7, 8, 9), partition = { 0 })
        assertTrue(check("key").second)
        assertFalse(check("partition").second)
    }

    @Test fun `repeats are counted and do not change the order`() {
        write(arrivals = (0 until 10) + listOf(2, 4))
        val (text, passed) = check()
        assertTrue(passed, text)
        assertLine(text, "Reader pillion: 10 different events, 2 repeats")
    }

    @Test fun `finds damaged contents and a key in two partitions`() {
        write(state = "damaged")
        assertFalse(check().second)
        clean(); directory.mkdirs()
        write(partition = { it % 3 })
        assertLine(check().first, "Keys in more than one partition: 2 of 2")
    }

    @Test fun `compares a real topic by contents`() {
        Journal(directory, "seen-native.a.1").use { it.write("0/1", "x"); it.write("0/2", "y") }
        Journal(directory, "seen-pillion.a.1").use { it.write("0/1", "x"); it.write("0/2", "y") }
        assertTrue(check().second)
        Journal(directory, "seen-pillion.b.1").use { it.write("0/2", "z") }
        assertFalse(check().second)
    }

    @Test fun `an event checks its own contents`() {
        val id = TestId("r", 7, 3)
        for (version in 1..2) assertTrue(PilotEvent.create(id, 99, 300, version).isIntact(id))
        assertFalse(PilotEvent.create(id, 99, 300, 2).copy(ratio = 2.0).isIntact(id))
        assertFalse(PilotEvent.create(id, 99, 300, 2).isIntact(id.copy(number = 8)))
        assertEquals(id, TestId.parse(id.toString()))
    }
}
