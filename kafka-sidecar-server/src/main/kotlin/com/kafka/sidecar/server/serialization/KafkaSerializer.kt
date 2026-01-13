package com.kafka.sidecar.server.serialization

import kotlinx.serialization.KSerializer
import kotlinx.serialization.json.Json
import kotlinx.serialization.serializer

/**
 * Kafka serializer interface
 */
interface KafkaSerializer<T> {
    fun serialize(topic: String, data: T): ByteArray
}

/**
 * Kafka deserializer interface
 */
interface KafkaDeserializer<T> {
    fun deserialize(topic: String, data: ByteArray): T
}

/**
 * JSON serializer using kotlinx.serialization
 */
class JsonKafkaSerializer<T>(
    private val serializer: KSerializer<T>,
    private val json: Json = Json { ignoreUnknownKeys = true }
) : KafkaSerializer<T> {
    override fun serialize(topic: String, data: T): ByteArray {
        return json.encodeToString(serializer, data).toByteArray()
    }
}

/**
 * JSON deserializer using kotlinx.serialization
 */
class JsonKafkaDeserializer<T>(
    private val deserializer: KSerializer<T>,
    private val json: Json = Json { ignoreUnknownKeys = true }
) : KafkaDeserializer<T> {
    override fun deserialize(topic: String, data: ByteArray): T {
        return json.decodeFromString(deserializer, data.decodeToString())
    }
}

/**
 * String serializer
 */
class StringKafkaSerializer : KafkaSerializer<String> {
    override fun serialize(topic: String, data: String): ByteArray {
        return data.toByteArray()
    }
}

/**
 * String deserializer
 */
class StringKafkaDeserializer : KafkaDeserializer<String> {
    override fun deserialize(topic: String, data: ByteArray): String {
        return data.decodeToString()
    }
}

/**
 * ByteArray pass-through serializer
 */
class ByteArrayKafkaSerializer : KafkaSerializer<ByteArray> {
    override fun serialize(topic: String, data: ByteArray): ByteArray {
        return data
    }
}

/**
 * ByteArray pass-through deserializer
 */
class ByteArrayKafkaDeserializer : KafkaDeserializer<ByteArray> {
    override fun deserialize(topic: String, data: ByteArray): ByteArray {
        return data
    }
}

/**
 * Helper to create serializers using reified types
 */
inline fun <reified T> jsonSerializer(json: Json = Json { ignoreUnknownKeys = true }): JsonKafkaSerializer<T> {
    return JsonKafkaSerializer(serializer(), json)
}

/**
 * Helper to create deserializers using reified types
 */
inline fun <reified T> jsonDeserializer(json: Json = Json { ignoreUnknownKeys = true }): JsonKafkaDeserializer<T> {
    return JsonKafkaDeserializer(serializer(), json)
}
