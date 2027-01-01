package pilot

import java.io.File
import java.io.FileOutputStream

/**
 * One file per process and purpose. Each line is handed to the operating system before the
 * call returns, so it survives when the pod is killed. A killed process can leave half a
 * line at the end, which the report ignores.
 */
class Journal(directory: File, name: String) : AutoCloseable {
    private val out = FileOutputStream(File(directory.apply { mkdirs() }, "$name.log"), true)
    @Synchronized fun write(vararg fields: Any?) =
        out.write(fields.joinToString("\t", postfix = "\n") { it?.toString() ?: "-" }.encodeToByteArray())
    override fun close() = out.close()

    companion object {
        fun read(file: File, line: (List<String>) -> Unit) = file.reader().use { reader ->
            val part = CharArray(65536)
            val text = StringBuilder()
            while (true) {
                val length = reader.read(part)
                if (length < 0) break // Without a line end, the line is not complete.
                var start = 0
                for (i in 0 until length) if (part[i] == '\n') {
                    line(text.append(part, start, i - start).split('\t'))
                    text.clear()
                    start = i + 1
                }
                text.append(part, start, length - start)
            }
        }
    }
}

/** A time that is later than every earlier one in this process, so that it also gives the order. */
object Clock {
    private val last = java.util.concurrent.atomic.AtomicLong()
    fun next(): Long = last.updateAndGet { maxOf(it + 1, micros()) }
}

/** What the handlers should do. It lies beside the journals, so it applies to every pod. */
class Control(directory: File) {
    data class Orders(val delayMillis: Long = 0, val fail: Int = -1, val reject: Int = -1)
    private val file = File(directory.apply { mkdirs() }, "control.txt")
    @Volatile private var read = 0L
    @Volatile private var orders = Orders()

    fun current(): Orders {
        val now = System.nanoTime()
        if (read == 0L || now - read > 500_000_000) {
            read = now
            orders = runCatching { file.readText().trim().split(' ') }.getOrNull()?.takeIf { it.size == 3 }
                ?.let { Orders(it[0].toLong(), it[1].toInt(), it[2].toInt()) } ?: Orders()
        }
        return orders
    }

    fun set(new: Orders) {
        val next = File(file.path + ".new")
        next.writeText("${new.delayMillis} ${new.fail} ${new.reject}")
        check(next.renameTo(file)) { "Cannot replace $file" }
        read = 0
    }
}
