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

import org.apache.avro.LogicalTypes
import org.apache.avro.Schema
import org.apache.avro.generic.*
import org.apache.avro.io.DecoderFactory
import org.apache.avro.util.Utf8
import java.nio.ByteBuffer
import java.time.Instant
import java.time.LocalDate
import java.time.LocalTime

private const val CONFLUENT_MAGIC_BYTE: Byte = 0
private const val CONFLUENT_HEADER_SIZE = 5

/** Decodes Confluent Schema Registry-framed Avro values into Feast feature rows. */
class AvroRecordDecoder(
    private val schemaProvider: AvroSchemaProvider,
) {
    @Throws(MalformedRecordException::class, SchemaRegistryException::class)
    fun decode(bytes: ByteArray): Map<String, Any?> {
        if (bytes.size < CONFLUENT_HEADER_SIZE) {
            throw MalformedRecordException("Avro record is shorter than the Confluent wire-format header")
        }
        if (bytes[0] != CONFLUENT_MAGIC_BYTE) {
            throw MalformedRecordException("Avro record does not start with the Confluent magic byte")
        }

        val schemaId = ((bytes[1].toInt() and 0xff) shl 24) or
                ((bytes[2].toInt() and 0xff) shl 16) or
                ((bytes[3].toInt() and 0xff) shl 8) or
                (bytes[4].toInt() and 0xff)
        val schema = schemaProvider.schemaForId(schemaId)
        if (schema.type != Schema.Type.RECORD) {
            throw MalformedRecordException("Avro schema id $schemaId is ${schema.type}; expected RECORD")
        }

        val decoder =
            DecoderFactory.get().binaryDecoder(bytes, CONFLUENT_HEADER_SIZE, bytes.size - CONFLUENT_HEADER_SIZE, null)
        val genericRecord = try {
            GenericDatumReader<GenericRecord>(schema).read(null, decoder)
        } catch (e: Exception) {
            throw MalformedRecordException("Avro record cannot be decoded with schema id $schemaId: ${e.message}", e)
        }
        return recordToMap(genericRecord, schema)
    }

    private fun recordToMap(record: IndexedRecord, schema: Schema): Map<String, Any?> {
        val out = LinkedHashMap<String, Any?>(schema.fields.size)
        for (field in schema.fields) {
            out[field.name()] = normalize(record.get(field.pos()), field.schema())
        }
        return out
    }

    private fun normalize(value: Any?, schema: Schema?): Any? {
        if (value == null) return null
        val effectiveSchema = effectiveSchema(schema, value)
        normalizeLogical(value, effectiveSchema)?.let { return it }

        return when (value) {
            is Utf8 -> value.toString()
            is CharSequence -> value.toString()
            is GenericData.EnumSymbol -> value.toString()
            is GenericFixed -> value.bytes().copyOf()
            is ByteBuffer -> value.toByteArray()
            is IndexedRecord -> recordToMap(value, effectiveSchema ?: value.schema)
            is Collection<*> -> {
                val elementSchema = effectiveSchema?.elementType
                value.map { normalize(it, elementSchema) }
            }

            is Map<*, *> -> {
                val valueSchema = effectiveSchema?.valueType
                val out = LinkedHashMap<String, Any?>(value.size)
                for ((k, v) in value) out[k.toString()] = normalize(v, valueSchema)
                out
            }

            else -> value
        }
    }

    private fun normalizeLogical(value: Any, schema: Schema?): Any? {
        val logicalType = schema?.logicalType ?: return null
        return when (logicalType) {
            is LogicalTypes.TimestampMillis -> if (value is Number) Instant.ofEpochMilli(value.toLong())
                .toString() else null

            is LogicalTypes.TimestampMicros -> if (value is Number) {
                val micros = value.toLong()
                Instant.ofEpochSecond(micros / 1_000_000, (micros % 1_000_000) * 1_000).toString()
            } else {
                null
            }

            is LogicalTypes.Date -> if (value is Number) LocalDate.ofEpochDay(value.toLong()).toString() else null
            is LogicalTypes.TimeMillis -> if (value is Number) LocalTime.ofNanoOfDay(value.toLong() * 1_000_000)
                .toString() else null

            is LogicalTypes.TimeMicros -> if (value is Number) LocalTime.ofNanoOfDay(value.toLong() * 1_000)
                .toString() else null

            else -> null
        }
    }

    private fun effectiveSchema(schema: Schema?, value: Any): Schema? {
        if (schema == null || schema.type != Schema.Type.UNION) return schema
        val nonNullBranches = schema.types.filter { it.type != Schema.Type.NULL }
        if (nonNullBranches.size == 1) return nonNullBranches.single()
        return nonNullBranches.firstOrNull { branch ->
            when (branch.type) {
                Schema.Type.RECORD -> value is IndexedRecord && value.schema.fullName == branch.fullName
                Schema.Type.STRING -> value is CharSequence
                Schema.Type.INT -> value is Int
                Schema.Type.LONG -> value is Long
                Schema.Type.FLOAT -> value is Float
                Schema.Type.DOUBLE -> value is Double
                Schema.Type.BOOLEAN -> value is Boolean
                Schema.Type.BYTES -> value is ByteBuffer
                Schema.Type.FIXED -> value is GenericFixed
                Schema.Type.ENUM -> value is GenericData.EnumSymbol
                Schema.Type.ARRAY -> value is Collection<*>
                Schema.Type.MAP -> value is Map<*, *>
                else -> false
            }
        }
    }

    private fun ByteBuffer.toByteArray(): ByteArray {
        val duplicate = duplicate()
        val out = ByteArray(duplicate.remaining())
        duplicate.get(out)
        return out
    }
}
