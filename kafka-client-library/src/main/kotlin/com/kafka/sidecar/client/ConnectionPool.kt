package com.kafka.sidecar.client

import io.github.oshai.kotlinlogging.KotlinLogging
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.sync.Semaphore
import kotlinx.coroutines.withTimeout
import java.util.concurrent.atomic.AtomicInteger

private val logger = KotlinLogging.logger {}

/**
 * Connection pool for TCP connections
 *
 * Manages a pool of reusable connections to the sidecar using proper async waiting
 */
class ConnectionPool(
    private val host: String,
    private val port: Int,
    private val maxConnections: Int = 10,
    private val acquireTimeoutMs: Long = 5000
) : AutoCloseable {

    private val availableConnections = Channel<TcpConnection>(maxConnections)
    private val semaphore = Semaphore(maxConnections)
    private val activeCount = AtomicInteger(0)
    private val createdCount = AtomicInteger(0)

    /**
     * Acquire connection from pool
     *
     * Returns existing connection or creates new one if pool not exhausted.
     * Uses semaphore for proper async waiting instead of busy-wait.
     */
    suspend fun acquire(): TcpConnection {
        return withTimeout(acquireTimeoutMs) {
            // Acquire permit from semaphore (blocks if pool exhausted)
            semaphore.acquire()

            try {
                // Try to get existing connection from channel
                val existingConn = availableConnections.tryReceive().getOrNull()
                if (existingConn != null && !existingConn.isClosed()) {
                    logger.trace { "Reusing connection from pool" }
                    return@withTimeout existingConn
                } else if (existingConn != null) {
                    // Connection was closed, decrement created count
                    createdCount.decrementAndGet()
                }

                // Create new connection
                val newConn = createConnection()
                logger.trace { "Created new connection (total: ${createdCount.get()})" }
                return@withTimeout newConn
            } catch (e: Exception) {
                // Release permit on error
                semaphore.release()
                throw e
            }
        }
    }

    /**
     * Release connection back to pool
     *
     * @param connection Connection to release
     */
    fun release(connection: TcpConnection) {
        if (!connection.isClosed()) {
            // Try to return to pool
            val offered = availableConnections.trySend(connection).isSuccess
            if (offered) {
                logger.trace { "Released connection to pool" }
            } else {
                // Pool channel full, close connection
                connection.close()
                createdCount.decrementAndGet()
                logger.trace { "Pool full, closed connection" }
            }
        } else {
            // Connection already closed
            createdCount.decrementAndGet()
            logger.trace { "Connection was closed, not returned to pool" }
        }

        // Always release semaphore permit
        semaphore.release()
    }

    /**
     * Create new TCP connection
     */
    private suspend fun createConnection(): TcpConnection {
        val count = createdCount.incrementAndGet()
        logger.debug { "Creating new connection to $host:$port (total: $count)" }
        return TcpConnection.connect(host, port)
    }

    /**
     * Get current pool statistics
     */
    fun getStats(): PoolStats {
        return PoolStats(
            available = availableConnections.isEmpty.let { if (it) 0 else 1 }, // Approximate
            active = maxConnections - semaphore.availablePermits,
            max = maxConnections,
            created = createdCount.get()
        )
    }

    /**
     * Close all connections in pool
     */
    override fun close() {
        logger.info { "Closing connection pool" }
        availableConnections.close()

        // Drain and close all connections
        while (true) {
            val conn = availableConnections.tryReceive().getOrNull() ?: break
            conn.close()
        }
    }
}

data class PoolStats(
    val available: Int,
    val active: Int,
    val max: Int,
    val created: Int = 0
)

class ConnectionPoolExhaustedException(message: String) : Exception(message)
