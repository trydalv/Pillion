package com.kafka.sidecar.protocol

import kotlinx.serialization.ExperimentalSerializationApi
import kotlinx.serialization.InternalSerializationApi
import kotlinx.serialization.KSerializer
import kotlinx.serialization.protobuf.ProtoBuf
import kotlinx.serialization.serializer
import kotlin.reflect.KClass

/**
 * Protocol serialization using ProtoBuf format
 *
 * ProtoBuf provides:
 * - Compact binary encoding (~30-50% smaller than JSON)
 * - Fast serialization/deserialization
 * - Schema evolution support
 */
object Serialization {

    @OptIn(ExperimentalSerializationApi::class)
    private val protoBuf = ProtoBuf {
        // Encode defaults to reduce wire size
        encodeDefaults = false
    }

    /**
     * Serialize object to ProtoBuf bytes
     *
     * @param serializer Kotlinx serializer for type T
     * @param obj Object to serialize
     * @return ProtoBuf-encoded bytes
     */
    fun <T> serialize(serializer: KSerializer<T>, obj: T): ByteArray {
        return protoBuf.encodeToByteArray(serializer, obj)
    }

    /**
     * Deserialize ProtoBuf bytes to object
     *
     * @param serializer Kotlinx serializer for type T
     * @param bytes ProtoBuf-encoded bytes
     * @return Deserialized object
     */
    fun <T> deserialize(serializer: KSerializer<T>, bytes: ByteArray): T {
        return protoBuf.decodeFromByteArray(serializer, bytes)
    }

    /**
     * Serialize object to ProtoBuf bytes (reified inline version)
     *
     * Usage: `Serialization.serialize(myObject)`
     */
    @OptIn(InternalSerializationApi::class)
    inline fun <reified T : Any> serialize(obj: T): ByteArray {
        return serialize(T::class.serializer(), obj)
    }

    /**
     * Deserialize ProtoBuf bytes to object (reified inline version)
     *
     * Usage: `Serialization.deserialize<MyType>(bytes)`
     */
    @OptIn(InternalSerializationApi::class)
    inline fun <reified T : Any> deserialize(bytes: ByteArray): T {
        return deserialize(T::class.serializer(), bytes)
    }

    /**
     * Get serializer for a KClass
     */
    @OptIn(InternalSerializationApi::class)
    fun <T : Any> serializerForClass(kClass: KClass<T>): KSerializer<T> {
        return kClass.serializer()
    }
}
