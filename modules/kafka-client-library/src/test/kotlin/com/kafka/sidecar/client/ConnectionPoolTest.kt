package com.kafka.sidecar.client

import kotlinx.coroutines.test.runTest
import kotlin.test.*

/**
 * Tests for ConnectionPool
 *
 * Note: ConnectionPool uses TcpConnection.connect() which requires a real server.
 * These tests focus on the pool's API and structure. Full integration tests with
 * actual connections are needed to test the complete behavior.
 */
class ConnectionPoolTest {

    @Test
    fun `ConnectionPool should be created with valid parameters`() {
        val pool = ConnectionPool("localhost", 7000, maxConnections = 10, acquireTimeoutMs = 5000)
        assertNotNull(pool)
        pool.close()
    }

    @Test
    fun `getStats should return initial state`() {
        val pool = ConnectionPool("localhost", 7000, maxConnections = 5)

        val stats = pool.getStats()

        assertEquals(0, stats.available, "Should have no available connections initially")
        assertEquals(0, stats.active, "Should have no active connections initially")
        assertEquals(5, stats.max, "Max connections should match constructor parameter")
        assertEquals(0, stats.created, "Should have created no connections initially")

        pool.close()
    }

    @Test
    fun `PoolStats should contain expected fields`() {
        val stats = PoolStats(available = 2, active = 3, max = 10, created = 5)

        assertEquals(2, stats.available)
        assertEquals(3, stats.active)
        assertEquals(10, stats.max)
        assertEquals(5, stats.created)
    }

    @Test
    fun `ConnectionPool should accept various maxConnections values`() {
        val pool1 = ConnectionPool("localhost", 7000, maxConnections = 1)
        assertEquals(1, pool1.getStats().max)
        pool1.close()

        val pool2 = ConnectionPool("localhost", 7000, maxConnections = 100)
        assertEquals(100, pool2.getStats().max)
        pool2.close()

        val pool3 = ConnectionPool("localhost", 7000, maxConnections = 10)
        assertEquals(10, pool3.getStats().max)
        pool3.close()
    }

    @Test
    fun `ConnectionPool should accept various timeout values`() {
        val pool1 = ConnectionPool("localhost", 7000, acquireTimeoutMs = 1000)
        assertNotNull(pool1)
        pool1.close()

        val pool2 = ConnectionPool("localhost", 7000, acquireTimeoutMs = 10000)
        assertNotNull(pool2)
        pool2.close()
    }

    @Test
    fun `close should be idempotent`() {
        val pool = ConnectionPool("localhost", 7000, maxConnections = 5)

        pool.close()
        pool.close()
        pool.close()

        // Should not throw exception
    }

    @Test
    fun `ConnectionPoolExhaustedException should be throwable`() {
        val exception = ConnectionPoolExhaustedException("Pool exhausted")

        assertEquals("Pool exhausted", exception.message)
        assertTrue(exception is Exception)
    }

    @Test
    fun `should support default maxConnections parameter`() {
        // ConnectionPool uses default maxConnections = 10
        val pool = ConnectionPool("localhost", 7000)
        assertEquals(10, pool.getStats().max)
        pool.close()
    }

    @Test
    fun `should support default acquireTimeoutMs parameter`() {
        // ConnectionPool uses default acquireTimeoutMs = 5000
        val pool = ConnectionPool("localhost", 7000, maxConnections = 5)
        assertNotNull(pool)
        pool.close()
    }

    @Test
    fun `PoolStats equality should work`() {
        val stats1 = PoolStats(available = 1, active = 2, max = 10, created = 3)
        val stats2 = PoolStats(available = 1, active = 2, max = 10, created = 3)
        val stats3 = PoolStats(available = 2, active = 2, max = 10, created = 3)

        assertEquals(stats1, stats2)
        assertNotEquals(stats1, stats3)
    }
}
