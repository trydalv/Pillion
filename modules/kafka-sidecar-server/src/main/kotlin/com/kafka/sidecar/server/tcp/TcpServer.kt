package com.kafka.sidecar.server.tcp

import io.ktor.network.selector.*
import io.ktor.network.sockets.*
import kotlinx.coroutines.*
import java.net.InetSocketAddress
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.logging.Level
import java.util.logging.Logger
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

private val logger = Logger.getLogger("com.kafka.sidecar.server.tcp.TcpServer")

/**
 * TCP server for handling client connections with graceful shutdown support
 *
 * Listens on specified port and spawns a ClientHandler coroutine for each connection.
 * Supports graceful shutdown: stops accepting new connections and waits for in-flight requests.
 */
class TcpServer(
    private val port: Int,
    private val router: RequestRouter
) {
    private val serverScope = CoroutineScope(Dispatchers.IO + SupervisorJob())
    private val selectorManager = SelectorManager(Dispatchers.IO)
    private val activeConnections = ConcurrentHashMap<Int, Job>()
    private val connectionIdCounter = AtomicInteger(0)

    @Volatile
    private var running = false

    @Volatile
    private var serverSocket: ServerSocket? = null

    /**
     * Start TCP server and accept connections
     */
    suspend fun start() {
        val socket = aSocket(selectorManager).tcp().bind("0.0.0.0", port)
        serverSocket = socket

        running = true
        logger.info("TCP server started on port $port")

        try {
            while (running) {
                val clientSocket = socket.accept()
                val remoteAddress = clientSocket.remoteAddress.toString()
                logger.fine("Accepted connection from $remoteAddress")

                val connectionId = connectionIdCounter.incrementAndGet()
                val job = serverScope.launch {
                    try {
                        handleClient(clientSocket, remoteAddress)
                    } finally {
                        activeConnections.remove(connectionId)
                    }
                }
                activeConnections[connectionId] = job
            }
        } catch (e: CancellationException) {
            logger.info("TCP server shutting down")
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Error in TCP server", e)
        } finally {
            socket.close()
        }
    }

    /**
     * Handle individual client connection
     */
    private suspend fun handleClient(socket: Socket, remoteAddress: String) {
        val handler = ClientHandler(socket, router)
        try {
            handler.handle()
        } catch (e: CancellationException) {
            logger.fine("Client handler cancelled: $remoteAddress")
        } catch (e: Exception) {
            logger.log(Level.SEVERE, "Error handling client: $remoteAddress", e)
        } finally {
            try {
                socket.close()
            } catch (e: Exception) {
                logger.log(Level.WARNING, "Error closing socket: $remoteAddress", e)
            }
            logger.fine("Connection closed: $remoteAddress")
        }
    }

    /**
     * Stop TCP server immediately
     */
    fun stop() {
        running = false
        serverSocket?.close()
        selectorManager.close()
        serverScope.cancel()
    }

    /**
     * Graceful shutdown - stop accepting new connections and wait for in-flight requests
     *
     * @param gracePeriod Maximum time to wait for in-flight requests (default: 30s)
     */
    suspend fun shutdown(gracePeriod: Duration = 30.seconds) {
        logger.info("Starting graceful shutdown (grace period: $gracePeriod)")

        // Stop accepting new connections
        running = false
        serverSocket?.close()

        // Wait for active connections to complete
        val activeCount = activeConnections.size
        if (activeCount > 0) {
            logger.info("Waiting for $activeCount active connections to complete")

            try {
                withTimeout(gracePeriod) {
                    // Wait for all connection jobs to complete
                    activeConnections.values.forEach { it.join() }
                }
                logger.info("All connections completed gracefully")
            } catch (e: TimeoutCancellationException) {
                val remaining = activeConnections.size
                logger.warning("Grace period expired with $remaining connections still active, forcing shutdown")
            }
        } else {
            logger.info("No active connections to wait for")
        }

        // Clean up resources
        selectorManager.close()
        serverScope.cancel()

        logger.info("Graceful shutdown completed")
    }

    /**
     * Get current server statistics
     */
    fun getStats(): ServerStats {
        return ServerStats(
            activeConnections = activeConnections.size,
            totalConnectionsAccepted = connectionIdCounter.get(),
            running = running
        )
    }
}

/**
 * Server statistics
 */
data class ServerStats(
    val activeConnections: Int,
    val totalConnectionsAccepted: Int,
    val running: Boolean
)
