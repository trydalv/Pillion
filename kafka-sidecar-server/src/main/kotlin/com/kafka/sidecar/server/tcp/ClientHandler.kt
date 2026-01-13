package com.kafka.sidecar.server.tcp

import com.kafka.sidecar.protocol.Message
import com.kafka.sidecar.protocol.Serialization
import io.github.oshai.kotlinlogging.KotlinLogging
import io.ktor.network.sockets.*
import io.ktor.utils.io.*
import io.ktor.utils.io.errors.IOException
import kotlin.coroutines.cancellation.CancellationException
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.channels.ClosedReceiveChannelException
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import java.nio.ByteBuffer

private val logger = KotlinLogging.logger {}

/**
 * Handles a single client TCP connection with request pipelining support
 *
 * Allows multiple concurrent requests to be processed simultaneously.
 * Requests are processed asynchronously while maintaining response order correlation via requestId.
 */
class ClientHandler(
    private val socket: Socket,
    private val router: RequestRouter
) {
    private val readChannel = socket.openReadChannel()
    private val writeChannel = socket.openWriteChannel(autoFlush = false)
    private val writeMutex = Mutex()
    private val responseChannel = Channel<Message>(Channel.UNLIMITED)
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
        logger.debug { "Client handler started with pipelining support" }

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
            logger.debug { "Client handler cancelled" }
        } catch (e: Exception) {
            logger.error(e) { "Error in client handler" }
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
                        logger.debug { "Client disconnected" }
                        break
                    }
                    logger.error(e) { "Failed to read message" }
                    continue
                }

                logger.debug { "Received message: version=${message.version}, type=${message.type}, requestId=${message.requestId}" }

                // Process request in separate coroutine (pipelining)
                handlerScope.launch {
                    try {
                        val response = router.route(message)
                        responseChannel.send(response)
                    } catch (e: Exception) {
                        logger.error(e) { "Error processing request ${message.requestId}" }
                    }
                }
            }
        } catch (e: Exception) {
            logger.error(e) { "Error in read loop" }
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
                    logger.debug { "Sent response: version=${response.version}, type=${response.type}, requestId=${response.requestId}" }
                } catch (e: Exception) {
                    logger.error(e) { "Failed to send response" }
                    break
                }
            }
        } catch (e: Exception) {
            logger.error(e) { "Error in write loop" }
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
