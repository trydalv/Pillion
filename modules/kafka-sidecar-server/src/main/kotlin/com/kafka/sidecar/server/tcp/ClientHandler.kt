package com.kafka.sidecar.server.tcp

import com.kafka.sidecar.protocol.Message
import com.kafka.sidecar.protocol.Serialization
import io.ktor.network.sockets.*
import io.ktor.utils.io.*
import kotlinx.io.IOException
import kotlin.coroutines.cancellation.CancellationException
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ClosedReceiveChannelException
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.nio.ByteBuffer
import java.util.logging.Level
import java.util.logging.Logger
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

private val logger = Logger.getLogger("com.kafka.sidecar.server.tcp.ClientHandler")

/**
 * Handles a single client TCP connection with request pipelining support
 *
 * Allows multiple concurrent requests to be processed simultaneously.
 * Requests are processed asynchronously while maintaining response order correlation via requestId.
 *
 * Features:
 * - Request pipelining: Multiple requests processed concurrently
 * - Backpressure: Bounded response channel (100 messages) prevents memory exhaustion
 * - Request timeout: Each request has a maximum processing time
 * - Graceful error handling: Timeouts and errors return error responses
 *
 * @param socket Client socket connection
 * @param router Request router for handling messages
 * @param requestTimeout Maximum time to process a single request (default: 30s)
 */
class ClientHandler(
    private val socket: Socket,
    private val router: RequestRouter,
    private val requestTimeout: Duration = 30.seconds
) {
    private val readChannel = socket.openReadChannel()
    private val writeChannel = socket.openWriteChannel(autoFlush = false)
    private val writeMutex = Mutex()
    // Bounded channel for backpressure - prevents memory exhaustion if client is slow
    private val responseChannel = Channel<Message>(capacity = 100)
    private val handlerScope = CoroutineScope(Dispatchers.IO + SupervisorJob())

    /**
     * Main message handling loop with pipelining
     *
     * Spawns separate coroutines for:
     * 1. Reading incoming requests
     * 2. Processing requests (concurrent)
     * 3. Writing outgoing responses
     */
    suspend fun handle() {
        logger.fine("Client handler started with pipelining support")

        try {
            coroutineScope {
                // Launch writer coroutine
                val writerJob = launch {
                    handleWrites()
                }

                // Launch reader coroutine
                val readerJob = launch {
                    handleReads()
                }

                // Wait for both to complete
                readerJob.join()
                responseChannel.close()
                writerJob.join()
            }
        } catch (e: CancellationException) {
            logger.fine("Client handler cancelled")
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Error in client handler", e)
            throw e
        } finally {
            handlerScope.cancel()
        }
    }

    /**
     * Read loop - reads requests and spawns processing coroutines
     */
    private suspend fun handleReads() {
        try {
            while (!socket.isClosed) {
                val message = try {
                    readMessage()
                } catch (e: Exception) {
                    if (e is ClosedReceiveChannelException || e is IOException) {
                        logger.fine("Client disconnected")
                        break
                    }
                    logger.log(Level.SEVERE, "Failed to read message", e)
                    continue
                }

                logger.fine("Received message: version=${message.version}, type=${message.type}, requestId=${message.requestId}")

                // Process request in separate coroutine (pipelining) with timeout
                handlerScope.launch {
                    try {
                        val response = withTimeout(requestTimeout) {
                            router.route(message)
                        }
                        responseChannel.send(response)
                    } catch (e: TimeoutCancellationException) {
                        logger.severe("Request ${message.requestId} timed out after $requestTimeout")
                        val errorResponse = router.createErrorResponse(
                            message.requestId,
                            "REQUEST_TIMEOUT",
                            "Request processing timed out after $requestTimeout"
                        )
                        responseChannel.send(errorResponse)
                    } catch (e: Exception) {
                        logger.log(Level.SEVERE, "Error processing request ${message.requestId}", e)
                        val errorResponse = router.createErrorResponse(
                            message.requestId,
                            "PROCESSING_ERROR",
                            e.message ?: "Unknown error"
                        )
                        responseChannel.send(errorResponse)
                    }
                }
            }
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Error in read loop", e)
        }
    }

    /**
     * Write loop - writes responses as they become available
     */
    private suspend fun handleWrites() {
        try {
            for (response in responseChannel) {
                try {
                    writeMessage(response)
                    logger.fine("Sent response: version=${response.version}, type=${response.type}, requestId=${response.requestId}")
                } catch (e: Exception) {
                    logger.log(Level.SEVERE, "Failed to send response", e)
                    break
                }
            }
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Error in write loop", e)
        }
    }

    /**
     * Read framed message from channel
     */
    private suspend fun readMessage(): Message {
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

        return Serialization.deserialize(payload)
    }

    /**
     * Write framed message to channel
     */
    private suspend fun writeMessage(message: Message) {
        val bytes = Serialization.serialize(message)

        writeMutex.withLock {
            // Write 4-byte length prefix
            val lengthBuffer = ByteBuffer.allocate(4).putInt(bytes.size).array()
            writeChannel.writeFully(lengthBuffer, 0, 4)

            // Write payload
            writeChannel.writeFully(bytes, 0, bytes.size)
            writeChannel.flush()
        }
    }

    companion object {
        private const val MAX_FRAME_SIZE = 10 * 1024 * 1024 // 10MB
    }
}
