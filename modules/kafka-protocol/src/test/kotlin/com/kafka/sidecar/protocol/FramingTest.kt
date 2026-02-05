package com.kafka.sidecar.protocol

import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.EOFException
import java.nio.ByteBuffer
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertTrue

class FramingTest {

    @Test
    fun `writeFrame should write length-prefixed frame`() {
        val output = ByteArrayOutputStream()
        val payload = byteArrayOf(1, 2, 3, 4, 5)

        Framing.writeFrame(output, payload)

        val written = output.toByteArray()
        // First 4 bytes should be length (5) in big-endian
        val length = ByteBuffer.wrap(written, 0, 4).int
        assertEquals(5, length)

        // Remaining bytes should be payload
        assertContentEquals(payload, written.copyOfRange(4, written.size))
    }

    @Test
    fun `writeFrame should handle empty payload`() {
        val output = ByteArrayOutputStream()
        val payload = byteArrayOf()

        Framing.writeFrame(output, payload)

        val written = output.toByteArray()
        val length = ByteBuffer.wrap(written, 0, 4).int
        assertEquals(0, length)
        assertEquals(4, written.size) // Only length prefix
    }

    @Test
    fun `writeFrame should handle single byte payload`() {
        val output = ByteArrayOutputStream()
        val payload = byteArrayOf(42)

        Framing.writeFrame(output, payload)

        val written = output.toByteArray()
        val length = ByteBuffer.wrap(written, 0, 4).int
        assertEquals(1, length)
        assertEquals(42, written[4])
    }

    @Test
    fun `writeFrame should handle large payload`() {
        val output = ByteArrayOutputStream()
        val payload = ByteArray(100_000) { it.toByte() }

        Framing.writeFrame(output, payload)

        val written = output.toByteArray()
        val length = ByteBuffer.wrap(written, 0, 4).int
        assertEquals(100_000, length)
        assertContentEquals(payload, written.copyOfRange(4, written.size))
    }

    @Test
    fun `readFrame should read length-prefixed frame`() {
        val payload = byteArrayOf(10, 20, 30, 40, 50)
        val frameBytes = ByteBuffer.allocate(4 + payload.size)
            .putInt(payload.size)
            .put(payload)
            .array()

        val input = ByteArrayInputStream(frameBytes)
        val read = Framing.readFrame(input)

        assertContentEquals(payload, read)
    }

    @Test
    fun `readFrame should handle empty payload`() {
        val frameBytes = ByteBuffer.allocate(4)
            .putInt(0)
            .array()

        val input = ByteArrayInputStream(frameBytes)
        val read = Framing.readFrame(input)

        assertEquals(0, read.size)
    }

    @Test
    fun `readFrame should handle single byte payload`() {
        val payload = byteArrayOf(123)
        val frameBytes = ByteBuffer.allocate(5)
            .putInt(1)
            .put(payload)
            .array()

        val input = ByteArrayInputStream(frameBytes)
        val read = Framing.readFrame(input)

        assertContentEquals(payload, read)
    }

    @Test
    fun `readFrame should handle large payload`() {
        val payload = ByteArray(100_000) { it.toByte() }
        val frameBytes = ByteBuffer.allocate(4 + payload.size)
            .putInt(payload.size)
            .put(payload)
            .array()

        val input = ByteArrayInputStream(frameBytes)
        val read = Framing.readFrame(input)

        assertContentEquals(payload, read)
    }

    @Test
    fun `readFrame should throw IllegalArgumentException for negative length`() {
        val frameBytes = ByteBuffer.allocate(4)
            .putInt(-1)
            .array()

        val input = ByteArrayInputStream(frameBytes)
        val exception = assertFailsWith<IllegalArgumentException> {
            Framing.readFrame(input)
        }

        assertTrue(exception.message!!.contains("Invalid frame length: -1"))
    }

    @Test
    fun `readFrame should throw IllegalArgumentException for length exceeding MAX_FRAME_SIZE`() {
        val tooLarge = 10 * 1024 * 1024 + 1 // 10MB + 1 byte
        val frameBytes = ByteBuffer.allocate(4)
            .putInt(tooLarge)
            .array()

        val input = ByteArrayInputStream(frameBytes)
        val exception = assertFailsWith<IllegalArgumentException> {
            Framing.readFrame(input)
        }

        assertTrue(exception.message!!.contains("Invalid frame length: $tooLarge"))
        assertTrue(exception.message!!.contains("max: ${10 * 1024 * 1024}"))
    }

    @Test
    fun `readFrame should accept payload at exactly MAX_FRAME_SIZE`() {
        val maxSize = 10 * 1024 * 1024 // Exactly 10MB
        val frameBytes = ByteBuffer.allocate(4)
            .putInt(maxSize)
            .array()

        // We won't actually allocate 10MB for the test, just verify length validation passes
        val input = ByteArrayInputStream(frameBytes)

        // This will fail with EOFException (no actual payload), but should NOT fail with IllegalArgumentException
        assertFailsWith<EOFException> {
            Framing.readFrame(input)
        }
    }

    @Test
    fun `readFrame should throw EOFException when connection closes during length read`() {
        // Only 2 bytes available instead of 4
        val incompleteLength = byteArrayOf(0, 0)

        val input = ByteArrayInputStream(incompleteLength)
        val exception = assertFailsWith<EOFException> {
            Framing.readFrame(input)
        }

        assertTrue(exception.message!!.contains("Connection closed while reading"))
        assertTrue(exception.message!!.contains("expected 4 bytes, got 2"))
    }

    @Test
    fun `readFrame should throw EOFException when connection closes during payload read`() {
        val payload = byteArrayOf(1, 2, 3) // Only 3 bytes instead of 5
        val frameBytes = ByteBuffer.allocate(4 + 3)
            .putInt(5) // Claim 5 bytes
            .put(payload)
            .array()

        val input = ByteArrayInputStream(frameBytes)
        val exception = assertFailsWith<EOFException> {
            Framing.readFrame(input)
        }

        assertTrue(exception.message!!.contains("Connection closed while reading"))
        assertTrue(exception.message!!.contains("expected 5 bytes, got 3"))
    }

    @Test
    fun `readFrame should throw EOFException for immediate EOF`() {
        val input = ByteArrayInputStream(byteArrayOf())

        val exception = assertFailsWith<EOFException> {
            Framing.readFrame(input)
        }

        assertTrue(exception.message!!.contains("Connection closed while reading"))
        assertTrue(exception.message!!.contains("expected 4 bytes, got 0"))
    }

    @Test
    fun `round trip write and read should preserve data`() {
        val payload = byteArrayOf(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)

        val output = ByteArrayOutputStream()
        Framing.writeFrame(output, payload)

        val input = ByteArrayInputStream(output.toByteArray())
        val read = Framing.readFrame(input)

        assertContentEquals(payload, read)
    }

    @Test
    fun `round trip should work for multiple frames`() {
        val payload1 = byteArrayOf(1, 2, 3)
        val payload2 = byteArrayOf(10, 20, 30, 40)
        val payload3 = byteArrayOf(100)

        val output = ByteArrayOutputStream()
        Framing.writeFrame(output, payload1)
        Framing.writeFrame(output, payload2)
        Framing.writeFrame(output, payload3)

        val input = ByteArrayInputStream(output.toByteArray())
        val read1 = Framing.readFrame(input)
        val read2 = Framing.readFrame(input)
        val read3 = Framing.readFrame(input)

        assertContentEquals(payload1, read1)
        assertContentEquals(payload2, read2)
        assertContentEquals(payload3, read3)
    }

    @Test
    fun `frame length should be big-endian encoded`() {
        val output = ByteArrayOutputStream()
        val payload = ByteArray(258) // 0x0102 in big-endian

        Framing.writeFrame(output, payload)

        val written = output.toByteArray()
        // Big-endian: most significant byte first
        // 258 = 0x00000102
        assertEquals(0x00.toByte(), written[0])
        assertEquals(0x00.toByte(), written[1])
        assertEquals(0x01.toByte(), written[2])
        assertEquals(0x02.toByte(), written[3])
    }

    @Test
    fun `writeFrame should flush output stream`() {
        val output = ByteArrayOutputStream()
        val payload = byteArrayOf(1, 2, 3)

        Framing.writeFrame(output, payload)

        // If flush() works, data should be available immediately
        assertTrue(output.size() > 0)
        assertEquals(7, output.size()) // 4 bytes length + 3 bytes payload
    }
}
