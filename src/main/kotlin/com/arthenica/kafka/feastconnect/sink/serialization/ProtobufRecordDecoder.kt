/*
 * Copyright (c) 2026 Taner Sener
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.arthenica.kafka.feastconnect.sink.serialization

import com.google.protobuf.*
import java.time.Instant

/** Decodes Confluent Schema Registry-framed Protobuf payloads. */
class ProtobufRecordDecoder(
    private val schemaProvider: RegisteredSchemaProvider,
    private val maxCacheSize: Int,
) {
    private val parser = ProtoSchemaParser()
    private val descriptors = object : LinkedHashMap<Int, Descriptors.FileDescriptor>(maxCacheSize, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<Int, Descriptors.FileDescriptor>?): Boolean =
            size > maxCacheSize
    }
    private val referenceDescriptors =
        object : LinkedHashMap<String, Descriptors.FileDescriptor>(maxCacheSize, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, Descriptors.FileDescriptor>?): Boolean =
                size > maxCacheSize
        }

    @Throws(MalformedRecordException::class, SchemaRegistryException::class)
    fun decode(schemaId: Int, bytes: ByteArray, indexesOffset: Int): Map<String, Any?> {
        val indexes = readMessageIndexes(bytes, indexesOffset)
        val descriptor = messageDescriptor(schemaId, indexes.indexes)
        val payloadOffset = indexes.nextOffset
        val message = try {
            DynamicMessage.parseFrom(descriptor, bytes.copyOfRange(payloadOffset, bytes.size))
        } catch (e: Exception) {
            throw MalformedRecordException(
                "Protobuf record cannot be decoded with schema id $schemaId: ${e.message}",
                e
            )
        }
        return messageToMap(message)
    }

    private fun messageDescriptor(schemaId: Int, indexes: List<Int>): Descriptors.Descriptor {
        val fileDescriptor = fileDescriptor(schemaId)
        if (indexes.isEmpty()) throw MalformedRecordException("Protobuf message indexes are empty for schema id $schemaId")
        var descriptor = fileDescriptor.messageTypes.getOrNull(indexes[0])
            ?: throw MalformedRecordException("Protobuf schema id $schemaId has no top-level message at index ${indexes[0]}")
        for (index in indexes.drop(1)) {
            descriptor = descriptor.nestedTypes.getOrNull(index)
                ?: throw MalformedRecordException("Protobuf schema id $schemaId has no nested message at index $index")
        }
        return descriptor
    }

    private fun fileDescriptor(schemaId: Int): Descriptors.FileDescriptor {
        synchronized(descriptors) {
            descriptors[schemaId]?.let { return it }
        }

        val registeredSchema = schemaProvider.registeredSchemaForId(schemaId)
        if (!registeredSchema.schemaType.equals("PROTOBUF", ignoreCase = true)) {
            throw SchemaRegistryException(
                "schema id $schemaId has unsupported schema type '${registeredSchema.schemaType}'",
                false,
            )
        }

        val descriptor = try {
            buildFileDescriptor("schema-$schemaId.proto", registeredSchema, mutableSetOf())
        } catch (e: Exception) {
            if (e is SchemaRegistryException) throw e
            throw SchemaRegistryException(
                "Schema Registry returned unsupported Protobuf schema for schema id $schemaId: ${e.message}",
                false,
                e,
            )
        }

        synchronized(descriptors) {
            descriptors[schemaId] = descriptor
        }
        return descriptor
    }

    private fun buildFileDescriptor(
        fileName: String,
        registeredSchema: RegisteredSchema,
        seenReferences: MutableSet<String>,
    ): Descriptors.FileDescriptor {
        if (!registeredSchema.schemaType.equals("PROTOBUF", ignoreCase = true)) {
            throw SchemaRegistryException(
                "schema reference $fileName has unsupported schema type '${registeredSchema.schemaType}'",
                false,
            )
        }
        val proto = try {
            parser.parse(registeredSchema.schema, fileName)
        } catch (e: Exception) {
            throw SchemaRegistryException("Schema Registry returned invalid Protobuf schema for $fileName", false, e)
        }
        val dependencies = proto.dependencyList.mapNotNull { importPath ->
            wellKnownDependency(importPath)
                ?: referencedDependency(importPath, registeredSchema.references, seenReferences)
        }.toTypedArray()
        return Descriptors.FileDescriptor.buildFrom(proto, dependencies)
    }

    private fun referencedDependency(
        importPath: String,
        references: List<SchemaReference>,
        seenReferences: MutableSet<String>,
    ): Descriptors.FileDescriptor? {
        val reference = references.firstOrNull { it.name == importPath } ?: return null
        val key = "${reference.subject}@${reference.version}"
        synchronized(referenceDescriptors) {
            referenceDescriptors[key]?.let { return it }
        }
        if (!seenReferences.add(key)) {
            throw SchemaRegistryException("Protobuf schema reference cycle detected at $key", false)
        }
        val registeredReference = schemaProvider.registeredSchemaForReference(reference.subject, reference.version)
        val descriptor = buildFileDescriptor(reference.name, registeredReference, seenReferences)
        seenReferences.remove(key)
        synchronized(referenceDescriptors) {
            referenceDescriptors[key] = descriptor
        }
        return descriptor
    }

    private fun readMessageIndexes(bytes: ByteArray, offset: Int): MessageIndexes {
        if (offset >= bytes.size) {
            throw MalformedRecordException("Protobuf record has no message indexes")
        }
        if (bytes[offset] == 0.toByte()) {
            return MessageIndexes(listOf(0), offset + 1)
        }

        val sizeResult = readVarint(bytes, offset)
        val size = decodeZigZag(sizeResult.value)
        if (size < 0) throw MalformedRecordException("Protobuf message index count is negative: $size")

        val indexes = ArrayList<Int>(size)
        var nextOffset = sizeResult.nextOffset
        repeat(size) {
            val indexResult = readVarint(bytes, nextOffset)
            val index = decodeZigZag(indexResult.value)
            if (index < 0) throw MalformedRecordException("Protobuf message index is negative: $index")
            indexes.add(index)
            nextOffset = indexResult.nextOffset
        }
        return MessageIndexes(indexes, nextOffset)
    }

    private fun readVarint(bytes: ByteArray, offset: Int): VarintResult {
        var shift = 0
        var result = 0
        var pos = offset
        while (pos < bytes.size && shift < 32) {
            val b = bytes[pos++].toInt() and 0xff
            result = result or ((b and 0x7f) shl shift)
            if ((b and 0x80) == 0) return VarintResult(result, pos)
            shift += 7
        }
        throw MalformedRecordException("Protobuf message indexes contain an invalid varint")
    }

    private fun decodeZigZag(value: Int): Int = (value ushr 1) xor -(value and 1)

    private fun messageToMap(message: DynamicMessage): Map<String, Any?> {
        val out = LinkedHashMap<String, Any?>(message.descriptorForType.fields.size)
        for (field in message.descriptorForType.fields) {
            val value = when {
                field.isMapField -> mapFieldValue(message.getField(field), field)
                field.isRepeated -> repeatedFieldValue(message.getField(field), field)
                field.javaType == Descriptors.FieldDescriptor.JavaType.MESSAGE && !message.hasField(field) -> null
                else -> normalizeValue(message.getField(field), field)
            }
            out[field.name] = value
        }
        return out
    }

    private fun mapFieldValue(value: Any, field: Descriptors.FieldDescriptor): Map<String, Any?> {
        val valueField = field.messageType.findFieldByName("value")
        val out = LinkedHashMap<String, Any?>()
        @Suppress("UNCHECKED_CAST")
        for (entry in value as List<DynamicMessage>) {
            out[entry.getField(field.messageType.findFieldByName("key")).toString()] =
                normalizeValue(entry.getField(valueField), valueField)
        }
        return out
    }

    private fun repeatedFieldValue(value: Any, field: Descriptors.FieldDescriptor): List<Any?> {
        @Suppress("UNCHECKED_CAST")
        return (value as List<Any?>).map { normalizeValue(it, field) }
    }

    private fun normalizeValue(value: Any?, field: Descriptors.FieldDescriptor): Any? {
        if (value == null) return null
        return when (field.javaType) {
            Descriptors.FieldDescriptor.JavaType.BYTE_STRING -> (value as ByteString).toByteArray()
            Descriptors.FieldDescriptor.JavaType.ENUM -> (value as Descriptors.EnumValueDescriptor).name
            Descriptors.FieldDescriptor.JavaType.MESSAGE -> normalizeMessageValue(value as DynamicMessage)
            else -> value
        }
    }

    private fun normalizeMessageValue(message: DynamicMessage): Any? =
        when (message.descriptorForType.fullName) {
            "google.protobuf.Timestamp" -> {
                val seconds = message.getField(message.descriptorForType.findFieldByName("seconds")) as Long
                val nanos = message.getField(message.descriptorForType.findFieldByName("nanos")) as Int
                Instant.ofEpochSecond(seconds, nanos.toLong()).toString()
            }

            "google.protobuf.StringValue",
            "google.protobuf.Int32Value",
            "google.protobuf.Int64Value",
            "google.protobuf.UInt32Value",
            "google.protobuf.UInt64Value",
            "google.protobuf.FloatValue",
            "google.protobuf.DoubleValue",
            "google.protobuf.BoolValue",
            "google.protobuf.BytesValue" -> {
                val valueField = message.descriptorForType.findFieldByName("value")
                normalizeValue(message.getField(valueField), valueField)
            }

            else -> messageToMap(message)
        }

    private fun wellKnownDependency(importPath: String): Descriptors.FileDescriptor? =
        when (importPath) {
            "google/protobuf/any.proto" -> AnyProto.getDescriptor()
            "google/protobuf/duration.proto" -> DurationProto.getDescriptor()
            "google/protobuf/empty.proto" -> EmptyProto.getDescriptor()
            "google/protobuf/field_mask.proto" -> FieldMaskProto.getDescriptor()
            "google/protobuf/source_context.proto" -> SourceContextProto.getDescriptor()
            "google/protobuf/struct.proto" -> StructProto.getDescriptor()
            "google/protobuf/timestamp.proto" -> TimestampProto.getDescriptor()
            "google/protobuf/type.proto" -> TypeProto.getDescriptor()
            "google/protobuf/wrappers.proto" -> WrappersProto.getDescriptor()
            else -> null
        }

    private data class MessageIndexes(val indexes: List<Int>, val nextOffset: Int)

    private data class VarintResult(val value: Int, val nextOffset: Int)
}
