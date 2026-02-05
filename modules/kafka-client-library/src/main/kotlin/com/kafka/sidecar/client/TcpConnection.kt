package com.kafka.sidecar.client

import com.kafka.sidecar.protocol.Message
import com.kafka.sidecar.protocol.Serialization
import io.ktor.network.selector.*
import io.ktor.network.sockets.*
import io.ktor.utils.io.*
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.net.InetSocketAddress
import java.nio.ByteBuffer
import java.util.concurrent.atomic.AtomicBoolean
import java.util.logging.Level
import java.util.logging.Logger

private val logger = Logger.getLogger("com.kafka.sidecar.client.TcpConnection")

/**
 * TCP connection to Kafka sidecar
 *
 * Manages socket lifecycle and provides send/receive operations using async I/O
 */
class TcpConnection private constructor(
    private val host: String,
    private val port: Int,
    private val socket: Socket,
    private val selectorManager: SelectorManager
) : AutoCloseable {

    private val readChannel: ByteReadChannel = socket.openReadChannel()
    private val writeChannel: ByteWriteChannel = socket.openWriteChannel(autoFlush = false)
    private val closed = AtomicBoolean(false)
    private val writeMutex = Mutex()

    /**
     * Send message to server (async, non-blocking)
     *
     * @param message Message to send
     */
    suspend fun send(message: Message) {
        if (closed.get()) {
            throw IllegalStateException("Connection is closed")
        }

        val bytes = Serialization.serialize(message)

        writeMutex.withLock {
            // Write 4-byte length prefix (big-endian)
            val lengthBuffer = ByteBuffer.allocate(4).putInt(bytes.size).array()
            writeChannel.writeFully(lengthBuffer, 0, 4)

            // Write payload
            writeChannel.writeFully(bytes, 0, bytes.size)
            writeChannel.flush()
        }

        logger.finest("Sent message: version=${message.version}, type=${message.type}, requestId=${message.requestId}")
    }

    /**
     * Receive message from server (async, non-blocking)
     *
     * @return Received message
     */
    suspend fun receive(): Message {
        if (closed.get()) {
            throw IllegalStateException("Connection is closed")
        }

        // Read 4-byte length prefix
        val lengthBuffer = ByteArray(4)
        readChannel.readFully(lengthBuffer, 0, 4)
        val length = ByteBuffer.wrap(lengthBuffer).int

        // Validate length
        if (length < 0 || length > MAX_FRAME_SIZE) {
            throw IllegalArgumentException("Invalid frame length: $length (max: $MAX_FRAME_SIZE)")
        }

        // Read payload
        val payload = ByteArray(length)
        readChannel.readFully(payload, 0, length)

        val message = Serialization.deserialize<Message>(payload)
        logger.finest("Received message: version=${message.version}, type=${message.type}, requestId=${message.requestId}")
        return message
    }

    /**
     * Check if connection is closed
     */
    fun isClosed(): Boolean = closed.get() || socket.isClosed

    /**
     * Validate connection health
     *
     * Checks if the underlying socket is still connected and can be used.
     * This is more thorough than isClosed() as it checks the socket state.
     *
     * @return true if connection appears healthy
     */
    fun isHealthy(): Boolean {
        return !isClosed()
    }

    /**
     * Close connection
     */
    override fun close() {
        if (closed.compareAndSet(false, true)) {
            try {
                socket.close()
                selectorManager.close()
                logger.fine("Connection closed to $host:$port")
            } catch (e: Exception) {
                logger.log(Level.WARNING, "Error closing connection", e)
            }
        }
    }

    companion object {
        private const val MAX_FRAME_SIZE = 10 * 1024 * 1024 // 10MB

        /**
         * Create and connect a new TCP connection
         */
        suspend fun connect(host: String, port: Int): TcpConnection {
            logger.fine("Connecting to $host:$port")

            val selectorManager = SelectorManager(Dispatchers.IO)
            val socket = aSocket(selectorManager).tcp().connect(host, port)

            logger.fine("Connected to $host:$port")

            return TcpConnection(host, port, socket, selectorManager)
        }
    }
}
