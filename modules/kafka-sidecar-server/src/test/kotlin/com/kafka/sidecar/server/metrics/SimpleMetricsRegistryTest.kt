package com.kafka.sidecar.server.metrics

import kotlin.test.*

class SimpleMetricsRegistryTest {

    private lateinit var registry: SimpleMetricsRegistry

    @BeforeTest
    fun setup() {
        registry = SimpleMetricsRegistry()
    }

    // Counter tests

    @Test
    fun `incrementCounter should increase counter value`() {
        registry.incrementCounter("test_counter")

        assertEquals(1L, registry.getCounter("test_counter"))
    }

    @Test
    fun `incrementCounter should handle multiple increments`() {
        registry.incrementCounter("test_counter")
        registry.incrementCounter("test_counter")
        registry.incrementCounter("test_counter")

        assertEquals(3L, registry.getCounter("test_counter"))
    }

    @Test
    fun `incrementCounter should support tags`() {
        registry.incrementCounter("requests", mapOf("method" to "GET", "status" to "200"))
        registry.incrementCounter("requests", mapOf("method" to "GET", "status" to "200"))
        registry.incrementCounter("requests", mapOf("method" to "POST", "status" to "201"))

        assertEquals(2L, registry.getCounter("requests", mapOf("method" to "GET", "status" to "200")))
        assertEquals(1L, registry.getCounter("requests", mapOf("method" to "POST", "status" to "201")))
    }

    @Test
    fun `incrementCounter should handle tag order independence`() {
        registry.incrementCounter("test", mapOf("a" to "1", "b" to "2"))
        registry.incrementCounter("test", mapOf("b" to "2", "a" to "1"))

        // Should be the same counter regardless of tag order
        assertEquals(2L, registry.getCounter("test", mapOf("a" to "1", "b" to "2")))
        assertEquals(2L, registry.getCounter("test", mapOf("b" to "2", "a" to "1")))
    }

    @Test
    fun `getCounter should return 0 for non-existent counter`() {
        assertEquals(0L, registry.getCounter("non_existent"))
    }

    @Test
    fun `getCounter should return 0 for non-existent counter with tags`() {
        assertEquals(0L, registry.getCounter("non_existent", mapOf("tag" to "value")))
    }

    @Test
    fun `incrementCounter should be thread-safe`() {
        val threads = (1..10).map {
            Thread {
                repeat(100) {
                    registry.incrementCounter("concurrent_counter")
                }
            }
        }

        threads.forEach { it.start() }
        threads.forEach { it.join() }

        assertEquals(1000L, registry.getCounter("concurrent_counter"))
    }

    // Gauge tests

    @Test
    fun `registerGauge should register gauge function`() {
        var value = 42.0
        registry.registerGauge("test_gauge") { value }

        val scrapeOutput = registry.scrape()

        assertTrue(scrapeOutput.contains("test_gauge 42.0"))
    }

    @Test
    fun `registerGauge should return current value on scrape`() {
        var value = 10.0
        registry.registerGauge("dynamic_gauge") { value }

        value = 20.0
        val scrapeOutput = registry.scrape()

        assertTrue(scrapeOutput.contains("dynamic_gauge 20.0"))
    }

    @Test
    fun `registerGauge should support tags`() {
        registry.registerGauge("memory_usage", mapOf("type" to "heap")) { 100.0 }
        registry.registerGauge("memory_usage", mapOf("type" to "non_heap")) { 50.0 }

        val scrapeOutput = registry.scrape()

        assertTrue(scrapeOutput.contains("memory_usage{type=\"heap\"} 100.0"))
        assertTrue(scrapeOutput.contains("memory_usage{type=\"non_heap\"} 50.0"))
    }

    // Scrape tests

    @Test
    fun `scrape should return empty string for no metrics`() {
        val output = registry.scrape()

        assertEquals("", output)
    }

    @Test
    fun `scrape should return Prometheus format for counters`() {
        registry.incrementCounter("http_requests_total", mapOf("method" to "GET"))
        registry.incrementCounter("http_requests_total", mapOf("method" to "GET"))
        registry.incrementCounter("http_requests_total", mapOf("method" to "POST"))

        val output = registry.scrape()

        assertTrue(output.contains("# HELP http_requests_total Total count"))
        assertTrue(output.contains("# TYPE http_requests_total counter"))
        assertTrue(output.contains("http_requests_total{method=\"GET\"} 2"))
        assertTrue(output.contains("http_requests_total{method=\"POST\"} 1"))
    }

    @Test
    fun `scrape should return Prometheus format for gauges`() {
        registry.registerGauge("cpu_usage", mapOf("core" to "0")) { 45.5 }
        registry.registerGauge("cpu_usage", mapOf("core" to "1")) { 67.8 }

        val output = registry.scrape()

        assertTrue(output.contains("# HELP cpu_usage Current value"))
        assertTrue(output.contains("# TYPE cpu_usage gauge"))
        assertTrue(output.contains("cpu_usage{core=\"0\"} 45.5"))
        assertTrue(output.contains("cpu_usage{core=\"1\"} 67.8"))
    }

    @Test
    fun `scrape should return metrics without tags`() {
        registry.incrementCounter("simple_counter")
        registry.incrementCounter("simple_counter")

        val output = registry.scrape()

        assertTrue(output.contains("# HELP simple_counter Total count"))
        assertTrue(output.contains("# TYPE simple_counter counter"))
        assertTrue(output.contains("simple_counter 2"))
    }

    @Test
    fun `scrape should handle multiple metrics`() {
        registry.incrementCounter("counter1")
        registry.incrementCounter("counter2")
        registry.registerGauge("gauge1") { 10.0 }

        val output = registry.scrape()

        assertTrue(output.contains("counter1"))
        assertTrue(output.contains("counter2"))
        assertTrue(output.contains("gauge1"))
    }

    @Test
    fun `scrape should group metrics by name`() {
        registry.incrementCounter("requests", mapOf("status" to "200"))
        registry.incrementCounter("requests", mapOf("status" to "404"))
        registry.incrementCounter("requests", mapOf("status" to "500"))

        val output = registry.scrape()

        // Should have one HELP and one TYPE for the metric group
        val helpCount = output.split("# HELP requests").size - 1
        val typeCount = output.split("# TYPE requests").size - 1

        assertEquals(1, helpCount)
        assertEquals(1, typeCount)

        // Should have three data lines
        assertTrue(output.contains("requests{status=\"200\"}"))
        assertTrue(output.contains("requests{status=\"404\"}"))
        assertTrue(output.contains("requests{status=\"500\"}"))
    }

    @Test
    fun `scrape should handle tags with special characters`() {
        registry.incrementCounter("test", mapOf("path" to "/api/v1"))

        val output = registry.scrape()

        assertTrue(output.contains("test{path=\"/api/v1\"}"))
    }

    @Test
    fun `scrape should handle empty tag values`() {
        registry.incrementCounter("test", mapOf("label" to ""))

        val output = registry.scrape()

        assertTrue(output.contains("test{label=\"\"}"))
    }

    @Test
    fun `scrape should sort tags for consistent output`() {
        registry.incrementCounter("metric", mapOf("z" to "1", "a" to "2", "m" to "3"))

        val output = registry.scrape()

        // Tags should be sorted alphabetically
        assertTrue(output.contains("metric{a=\"2\",m=\"3\",z=\"1\"}"))
    }

    // Integration tests

    @Test
    fun `should handle realistic metrics scenario`() {
        // Simulate some realistic metrics
        registry.incrementCounter("kafka_producer_messages_sent_total", mapOf("topic" to "orders"))
        registry.incrementCounter("kafka_producer_messages_sent_total", mapOf("topic" to "orders"))
        registry.incrementCounter("kafka_producer_messages_sent_total", mapOf("topic" to "payments"))

        registry.incrementCounter("kafka_producer_messages_failed_total", mapOf("topic" to "orders"))

        registry.registerGauge("kafka_consumer_lag", mapOf("topic" to "orders", "partition" to "0")) { 150.0 }
        registry.registerGauge("kafka_consumer_lag", mapOf("topic" to "orders", "partition" to "1")) { 75.0 }

        registry.incrementCounter("tcp_connections_total")
        registry.incrementCounter("tcp_connections_total")
        registry.incrementCounter("tcp_connections_total")

        registry.registerGauge("tcp_connections_active") { 3.0 }

        val output = registry.scrape()

        // Verify key metrics are present
        assertTrue(output.contains("kafka_producer_messages_sent_total{topic=\"orders\"} 2"))
        assertTrue(output.contains("kafka_producer_messages_sent_total{topic=\"payments\"} 1"))
        assertTrue(output.contains("kafka_producer_messages_failed_total{topic=\"orders\"} 1"))
        assertTrue(output.contains("kafka_consumer_lag{partition=\"0\",topic=\"orders\"} 150.0"))
        assertTrue(output.contains("kafka_consumer_lag{partition=\"1\",topic=\"orders\"} 75.0"))
        assertTrue(output.contains("tcp_connections_total 3"))
        assertTrue(output.contains("tcp_connections_active 3.0"))
    }

    @Test
    fun `should handle high volume of metrics`() {
        // Create 100 different metrics
        repeat(100) { i ->
            registry.incrementCounter("metric_$i")
            registry.registerGauge("gauge_$i") { i.toDouble() }
        }

        val output = registry.scrape()

        // Verify all metrics are present
        repeat(100) { i ->
            assertTrue(output.contains("metric_$i"))
            assertTrue(output.contains("gauge_$i"))
        }
    }

    @Test
    fun `scrape should be consistent across multiple calls`() {
        registry.incrementCounter("test_counter")
        registry.registerGauge("test_gauge") { 42.0 }

        val output1 = registry.scrape()
        val output2 = registry.scrape()

        assertEquals(output1, output2)
    }
}
