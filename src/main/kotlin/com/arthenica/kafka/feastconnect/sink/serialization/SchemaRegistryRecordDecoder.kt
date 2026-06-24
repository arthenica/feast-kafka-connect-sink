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

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.avro.Schema
import java.nio.charset.StandardCharsets

private const val SCHEMA_REGISTRY_MAGIC_BYTE: Byte = 0
private const val SCHEMA_REGISTRY_HEADER_SIZE = 5

/**
 * Decodes Confluent Schema Registry-framed record values.
 *
 * Supported schema types:
 *  - AVRO: binary Avro payload decoded using the writer schema
 *  - JSON / JSON_SCHEMA: UTF-8 JSON object payload
 *  - PROTOBUF: Confluent-framed Protobuf payload decoded using the selected message descriptor
 */
class SchemaRegistryRecordDecoder(
    private val schemaProvider: RegisteredSchemaProvider,
    private val mapper: ObjectMapper,
    maxParsedSchemas: Int = 1000,
) {
    private val avroDecoder = AvroRecordDecoder(CachingAvroSchemaProvider(schemaProvider, maxParsedSchemas))
    private val protobufDecoder = ProtobufRecordDecoder(schemaProvider, maxParsedSchemas)

    @Throws(MalformedRecordException::class, SchemaRegistryException::class)
    fun decode(bytes: ByteArray): Map<String, Any?> {
        val schemaId = schemaId(bytes)
        val registeredSchema = schemaProvider.registeredSchemaForId(schemaId)
        return when (registeredSchema.schemaType.uppercase()) {
            "AVRO" -> avroDecoder.decode(bytes)
            "JSON", "JSON_SCHEMA" -> decodeJson(schemaId, bytes)
            "PROTOBUF" -> protobufDecoder.decode(schemaId, bytes, SCHEMA_REGISTRY_HEADER_SIZE)
            else -> throw MalformedRecordException(
                "schema id $schemaId has unsupported schema type '${registeredSchema.schemaType}'",
            )
        }
    }

    private fun schemaId(bytes: ByteArray): Int {
        if (bytes.size < SCHEMA_REGISTRY_HEADER_SIZE) {
            throw MalformedRecordException("record is shorter than the Confluent wire-format header")
        }
        if (bytes[0] != SCHEMA_REGISTRY_MAGIC_BYTE) {
            throw MalformedRecordException("record does not start with the Confluent magic byte")
        }
        return ((bytes[1].toInt() and 0xff) shl 24) or
                ((bytes[2].toInt() and 0xff) shl 16) or
                ((bytes[3].toInt() and 0xff) shl 8) or
                (bytes[4].toInt() and 0xff)
    }

    private fun decodeJson(schemaId: Int, bytes: ByteArray): Map<String, Any?> {
        val json = String(
            bytes,
            SCHEMA_REGISTRY_HEADER_SIZE,
            bytes.size - SCHEMA_REGISTRY_HEADER_SIZE,
            StandardCharsets.UTF_8,
        )
        if (json.isBlank()) throw MalformedRecordException("JSON Schema record for schema id $schemaId has an empty payload")

        val parsed = try {
            mapper.readValue(json, Any::class.java)
        } catch (e: Exception) {
            throw MalformedRecordException(
                "JSON Schema record for schema id $schemaId is not valid JSON: ${e.message}",
                e
            )
        }
        if (parsed !is Map<*, *>) {
            throw MalformedRecordException("JSON Schema record for schema id $schemaId is not a JSON object")
        }

        val out = LinkedHashMap<String, Any?>(parsed.size)
        for ((k, v) in parsed) {
            if (k == null) throw MalformedRecordException("JSON Schema record for schema id $schemaId contains a null field name")
            out[k.toString()] = v
        }
        return out
    }

    private class CachingAvroSchemaProvider(
        private val schemaProvider: RegisteredSchemaProvider,
        private val maxCacheSize: Int,
    ) : AvroSchemaProvider {
        private val cache = object : LinkedHashMap<Int, Schema>(maxCacheSize, 0.75f, true) {
            override fun removeEldestEntry(eldest: MutableMap.MutableEntry<Int, Schema>?): Boolean =
                size > maxCacheSize
        }

        override fun schemaForId(id: Int): Schema {
            synchronized(cache) {
                cache[id]?.let { return it }
            }

            val registeredSchema = schemaProvider.registeredSchemaForId(id)
            if (!registeredSchema.schemaType.equals("AVRO", ignoreCase = true)) {
                throw SchemaRegistryException(
                    "schema id $id has unsupported schema type '${registeredSchema.schemaType}'",
                    false,
                )
            }
            val avroSchema = try {
                Schema.Parser().parse(registeredSchema.schema)
            } catch (e: Exception) {
                throw SchemaRegistryException(
                    "Schema Registry returned invalid Avro schema for schema id $id",
                    false,
                    e
                )
            }

            synchronized(cache) {
                cache[id] = avroSchema
            }
            return avroSchema
        }
    }
}
