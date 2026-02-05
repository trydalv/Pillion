package com.kafka.sidecar.server.config

import kotlin.test.*

class KafkaConfigTest {

    // KafkaConfig tests

    @Test
    fun `KafkaConfig should use default values`() {
        val config = KafkaConfig(bootstrapServers = "localhost:9092")

        assertEquals("localhost:9092", config.bootstrapServers)
        assertEquals(ProducerConfig(), config.producer)
        assertEquals(ConsumerConfig(), config.consumer)
        assertEquals(RackConfig(), config.rack)
    }

    @Test
    fun `KafkaConfig should accept custom values`() {
        val producerConfig = ProducerConfig(compressionType = CompressionType.SNAPPY)
        val consumerConfig = ConsumerConfig(groupId = "custom-group")
        val rackConfig = RackConfig(enabled = true)

        val config = KafkaConfig(
            bootstrapServers = "kafka1:9092,kafka2:9092",
            producer = producerConfig,
            consumer = consumerConfig,
            rack = rackConfig
        )

        assertEquals("kafka1:9092,kafka2:9092", config.bootstrapServers)
        assertEquals(CompressionType.SNAPPY, config.producer.compressionType)
        assertEquals("custom-group", config.consumer.groupId)
        assertTrue(config.rack.enabled)
    }

    // ProducerConfig tests

    @Test
    fun `ProducerConfig should use platform-enforced defaults`() {
        val config = ProducerConfig()

        assertEquals(CompressionType.LZ4, config.compressionType)
        assertEquals(Acks.ALL, config.acks)
        assertTrue(config.enableIdempotence)
    }

    @Test
    fun `ProducerConfig should use tunable defaults`() {
        val config = ProducerConfig()

        assertEquals(10L, config.lingerMs)
        assertEquals(16384, config.batchSize)
        assertEquals(5, config.maxInFlightRequestsPerConnection)
        assertEquals(Int.MAX_VALUE, config.retries)
        assertEquals(30000, config.requestTimeoutMs)
        assertEquals(120000, config.deliveryTimeoutMs)
    }

    @Test
    fun `ProducerConfig should accept custom values`() {
        val config = ProducerConfig(
            compressionType = CompressionType.GZIP,
            acks = Acks.ONE,
            enableIdempotence = false,
            lingerMs = 20,
            batchSize = 32768,
            maxInFlightRequestsPerConnection = 10,
            retries = 5,
            requestTimeoutMs = 60000,
            deliveryTimeoutMs = 240000
        )

        assertEquals(CompressionType.GZIP, config.compressionType)
        assertEquals(Acks.ONE, config.acks)
        assertFalse(config.enableIdempotence)
        assertEquals(20L, config.lingerMs)
        assertEquals(32768, config.batchSize)
        assertEquals(10, config.maxInFlightRequestsPerConnection)
        assertEquals(5, config.retries)
        assertEquals(60000, config.requestTimeoutMs)
        assertEquals(240000, config.deliveryTimeoutMs)
    }

    @Test
    fun `ProducerConfig toProperties should return correct map`() {
        val config = ProducerConfig(
            compressionType = CompressionType.SNAPPY,
            acks = Acks.ALL,
            lingerMs = 15
        )

        val props = config.toProperties()

        assertEquals("snappy", props["compression.type"])
        assertEquals("all", props["acks"])
        assertEquals(true, props["enable.idempotence"])
        assertEquals(15L, props["linger.ms"])
        assertEquals(16384, props["batch.size"])
        assertEquals(5, props["max.in.flight.requests.per.connection"])
        assertEquals(Int.MAX_VALUE, props["retries"])
        assertEquals(30000, props["request.timeout.ms"])
        assertEquals(120000, props["delivery.timeout.ms"])
    }

    @Test
    fun `ProducerConfig toProperties should include custom properties`() {
        val config = ProducerConfig(
            customProperties = mapOf(
                "custom.property.1" to "value1",
                "custom.property.2" to "value2"
            )
        )

        val props = config.toProperties()

        assertEquals("value1", props["custom.property.1"])
        assertEquals("value2", props["custom.property.2"])
    }

    // ConsumerConfig tests

    @Test
    fun `ConsumerConfig should use platform-enforced defaults`() {
        val config = ConsumerConfig()

        assertFalse(config.enableAutoCommit)
        assertEquals(IsolationLevel.READ_COMMITTED, config.isolationLevel)
        assertEquals(AutoOffsetReset.EARLIEST, config.autoOffsetReset)
    }

    @Test
    fun `ConsumerConfig should use tunable defaults`() {
        val config = ConsumerConfig()

        assertEquals("default-group", config.groupId)
        assertEquals(10000, config.sessionTimeoutMs)
        assertEquals(3000, config.heartbeatIntervalMs)
        assertEquals(500, config.maxPollRecords)
        assertEquals(300000, config.maxPollIntervalMs)
        assertEquals(1, config.fetchMinBytes)
        assertEquals(500, config.fetchMaxWaitMs)
    }

    @Test
    fun `ConsumerConfig should accept custom values`() {
        val config = ConsumerConfig(
            enableAutoCommit = true,
            isolationLevel = IsolationLevel.READ_UNCOMMITTED,
            autoOffsetReset = AutoOffsetReset.LATEST,
            groupId = "test-group",
            sessionTimeoutMs = 20000,
            heartbeatIntervalMs = 6000,
            maxPollRecords = 1000,
            maxPollIntervalMs = 600000,
            fetchMinBytes = 10,
            fetchMaxWaitMs = 1000
        )

        assertTrue(config.enableAutoCommit)
        assertEquals(IsolationLevel.READ_UNCOMMITTED, config.isolationLevel)
        assertEquals(AutoOffsetReset.LATEST, config.autoOffsetReset)
        assertEquals("test-group", config.groupId)
        assertEquals(20000, config.sessionTimeoutMs)
        assertEquals(6000, config.heartbeatIntervalMs)
        assertEquals(1000, config.maxPollRecords)
        assertEquals(600000, config.maxPollIntervalMs)
        assertEquals(10, config.fetchMinBytes)
        assertEquals(1000, config.fetchMaxWaitMs)
    }

    @Test
    fun `ConsumerConfig toProperties should return correct map`() {
        val config = ConsumerConfig(
            isolationLevel = IsolationLevel.READ_UNCOMMITTED,
            groupId = "my-group"
        )

        val props = config.toProperties()

        assertEquals(false, props["enable.auto.commit"])
        assertEquals("read_uncommitted", props["isolation.level"])
        assertEquals("earliest", props["auto.offset.reset"])
        assertEquals("my-group", props["group.id"])
        assertEquals(10000, props["session.timeout.ms"])
        assertEquals(3000, props["heartbeat.interval.ms"])
        assertEquals(500, props["max.poll.records"])
        assertEquals(300000, props["max.poll.interval.ms"])
        assertEquals(1, props["fetch.min.bytes"])
        assertEquals(500, props["fetch.max.wait.ms"])
    }

    @Test
    fun `ConsumerConfig toProperties should include custom properties`() {
        val config = ConsumerConfig(
            customProperties = mapOf(
                "consumer.custom.1" to "value1",
                "consumer.custom.2" to "value2"
            )
        )

        val props = config.toProperties()

        assertEquals("value1", props["consumer.custom.1"])
        assertEquals("value2", props["consumer.custom.2"])
    }

    // RackConfig tests

    @Test
    fun `RackConfig should use defaults`() {
        val config = RackConfig()

        assertFalse(config.enabled)
        assertEquals(RackSource.ENV, config.source)
        assertEquals("POD_ZONE", config.envVar)
        assertNull(config.staticValue)
    }

    @Test
    fun `RackConfig should accept custom values`() {
        val config = RackConfig(
            enabled = true,
            source = RackSource.STATIC,
            envVar = "CUSTOM_ZONE",
            staticValue = "us-east-1a"
        )

        assertTrue(config.enabled)
        assertEquals(RackSource.STATIC, config.source)
        assertEquals("CUSTOM_ZONE", config.envVar)
        assertEquals("us-east-1a", config.staticValue)
    }

    @Test
    fun `getRackId should return null when disabled`() {
        val config = RackConfig(enabled = false)

        assertNull(config.getRackId())
    }

    @Test
    fun `getRackId should return null when source is DISABLED`() {
        val config = RackConfig(enabled = true, source = RackSource.DISABLED)

        assertNull(config.getRackId())
    }

    @Test
    fun `getRackId should return staticValue when source is STATIC`() {
        val config = RackConfig(
            enabled = true,
            source = RackSource.STATIC,
            staticValue = "us-west-2b"
        )

        assertEquals("us-west-2b", config.getRackId())
    }

    @Test
    fun `getRackId should return environment variable when source is ENV`() {
        // Note: This test depends on actual environment variables
        // In a real test environment, you'd mock System.getenv()
        val config = RackConfig(
            enabled = true,
            source = RackSource.ENV,
            envVar = "PATH" // Using PATH as it's always available
        )

        val rackId = config.getRackId()
        // PATH should exist on all systems
        assertNotNull(rackId)
    }

    // Enum tests

    @Test
    fun `CompressionType enum should have correct values`() {
        assertEquals("none", CompressionType.NONE.value)
        assertEquals("gzip", CompressionType.GZIP.value)
        assertEquals("snappy", CompressionType.SNAPPY.value)
        assertEquals("lz4", CompressionType.LZ4.value)
        assertEquals("zstd", CompressionType.ZSTD.value)
    }

    @Test
    fun `Acks enum should have correct values`() {
        assertEquals("0", Acks.ZERO.value)
        assertEquals("1", Acks.ONE.value)
        assertEquals("all", Acks.ALL.value)
    }

    @Test
    fun `IsolationLevel enum should have correct values`() {
        assertEquals("read_uncommitted", IsolationLevel.READ_UNCOMMITTED.value)
        assertEquals("read_committed", IsolationLevel.READ_COMMITTED.value)
    }

    @Test
    fun `AutoOffsetReset enum should have correct values`() {
        assertEquals("earliest", AutoOffsetReset.EARLIEST.value)
        assertEquals("latest", AutoOffsetReset.LATEST.value)
        assertEquals("none", AutoOffsetReset.NONE.value)
    }

    @Test
    fun `RackSource enum should have all expected values`() {
        val values = RackSource.values()

        assertTrue(values.contains(RackSource.ENV))
        assertTrue(values.contains(RackSource.STATIC))
        assertTrue(values.contains(RackSource.DISABLED))
        assertEquals(3, values.size)
    }
}
