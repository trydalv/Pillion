package com.kafka.sidecar.protocol

import java.io.EOFException
import java.io.InputStream
import java.io.OutputStream
import java.nio.ByteBuffer

/**
 * Length-prefixed message framing for TCP protocol
 *
 * Frame format: [4-byte length (big-endian)] [N-byte payload]
 */
object Framing {

    /**
     * Write a framed message to output stream
     *
     * @param output Output stream
     * @param data Payload to write
     */
    fun writeFrame(output: OutputStream, data: ByteArray) {
        // Write 4-byte length prefix (big-endian)
        val lengthBytes = ByteBuffer.allocate(4)
            .putInt(data.size)
            .array()

        output.write(lengthBytes)
        output.write(data)
        output.flush()
    }

    /**
     * Read a framed message from input stream
     *
     * @param input Input stream
     * @return Payload bytes
     * @throws EOFException if connection closed before full message read
     */
    fun readFrame(input: InputStream): ByteArray {
        // Read 4-byte length prefix
        val lengthBytes = readExactly(input, 4)
        val length = ByteBuffer.wrap(lengthBytes).int

        // Validate length (protect against memory exhaustion)
        if (length < 0 || length > MAX_FRAME_SIZE) {
            throw IllegalArgumentException("Invalid frame length: $length (max: $MAX_FRAME_SIZE)")
        }

        // Read payload
        return readExactly(input, length)
    }

    /**
     * Read exactly N bytes from input stream
     *
     * @param input Input stream
     * @param size Number of bytes to read
     * @return Byte array of exactly size bytes
     * @throws EOFException if connection closed before N bytes read
     */
    private fun readExactly(input: InputStream, size: Int): ByteArray {
        val buffer = ByteArray(size)
        var totalRead = 0

        while (totalRead < size) {
            val n = input.read(buffer, totalRead, size - totalRead)
            if (n == -1) {
                throw EOFException("Connection closed while reading (expected $size bytes, got $totalRead)")
            }
            totalRead += n
        }

        return buffer
    }

    /**
     * Maximum frame size: 10MB
     *
     * This prevents memory exhaustion from malicious/corrupt frames
     */
    private const val MAX_FRAME_SIZE = 10 * 1024 * 1024
}
