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
import org.apache.kafka.connect.data.Struct
import org.apache.kafka.connect.data.Timestamp
import org.apache.kafka.connect.sink.SinkRecord
import java.time.Instant
import java.time.OffsetDateTime
import java.time.format.DateTimeParseException
import java.util.Date

/**
 * Converts a [SinkRecord] value into a validated [FeatureRow].
 *
 * Accepts three value shapes:
 *  - [Map] — from `JsonConverter` with `schemas.enable=false`
 *  - [String] — raw JSON via `StringConverter`
 *  - [Struct] — schemaful records
 *  - [ByteArray] — Confluent Schema Registry-framed Avro, JSON Schema, or Protobuf when a
 *    [SchemaRegistryRecordDecoder] is configured
 *
 * Validation guarantees the event timestamp field is present and ISO-8601 parseable and that
 * every configured entity key field is present and non-blank. Text timestamps retain their
 * original representation. Fields using Kafka Connect's built-in [Timestamp] type are converted
 * from decoded Java [Date] values to UTC ISO-8601 strings; schema-registry-specific runtime
 * values are also normalized for JSON.
 */
class RecordConverter(
    private val eventTimestampField: String,
    private val entityKeyFields: List<String>,
    private val mapper: ObjectMapper,
    private val avroDecoder: AvroRecordDecoder? = null,
    private val schemaRegistryDecoder: SchemaRegistryRecordDecoder? = null,
) {
    @Throws(MalformedRecordException::class, SchemaRegistryException::class)
    fun convert(record: SinkRecord): FeatureRow {
        val value = record.value()
            ?: throw MalformedRecordException("record value is null")

        val values: Map<String, Any?> = when (value) {
            is Map<*, *> -> toStringKeyedMap(value)
            is String -> parseJson(value)
            is Struct -> fromStruct(value)
            is ByteArray -> decodeSchemaRegistryBytes(value)
            else -> throw MalformedRecordException(
                "unsupported record value type ${value.javaClass.name}; " +
                        "expected JSON object, JSON string, Struct, or Schema Registry-framed bytes",
            )
        }

        validateTimestamp(values)
        validateEntityKeys(values)
        return FeatureRow(values)
    }

    private fun toStringKeyedMap(value: Map<*, *>): Map<String, Any?> {
        val out = LinkedHashMap<String, Any?>(value.size)
        for ((k, v) in value) {
            if (k == null) throw MalformedRecordException("record contains a null field name")
            out[k.toString()] = v
        }
        return out
    }

    private fun parseJson(json: String): Map<String, Any?> {
        if (json.isBlank()) throw MalformedRecordException("record value is an empty string")
        val parsed = try {
            mapper.readValue(json, Map::class.java)
        } catch (e: Exception) {
            throw MalformedRecordException("record value is not valid JSON: ${e.message}", e)
        }
        return toStringKeyedMap(parsed ?: throw MalformedRecordException("record value is JSON null"))
    }

    private fun fromStruct(struct: Struct): Map<String, Any?> {
        val out = LinkedHashMap<String, Any?>()
        for (field in struct.schema().fields()) {
            val value = struct.get(field)
            out[field.name()] = if (field.schema().name() == Timestamp.LOGICAL_NAME && value is Date) {
                value.toInstant().toString()
            } else {
                value
            }
        }
        return out
    }

    private fun decodeSchemaRegistryBytes(bytes: ByteArray): Map<String, Any?> =
        schemaRegistryDecoder?.decode(bytes)
            ?: avroDecoder?.decode(bytes)
            ?: throw MalformedRecordException(
                "received Schema Registry-framed bytes but 'schema.registry.url' is not configured",
            )

    private fun validateTimestamp(values: Map<String, Any?>) {
        if (!values.containsKey(eventTimestampField)) {
            throw MalformedRecordException("missing event timestamp field '$eventTimestampField'")
        }
        val raw = values[eventTimestampField]
            ?: throw MalformedRecordException("event timestamp field '$eventTimestampField' is null")
        val text = raw.toString()
        try {
            OffsetDateTime.parse(text)
        } catch (offsetFailure: DateTimeParseException) {
            try {
                Instant.parse(text)
            } catch (instantFailure: DateTimeParseException) {
                throw MalformedRecordException(
                    "event timestamp field '$eventTimestampField' is not ISO-8601: '$text'",
                    instantFailure,
                )
            }
        }
    }

    private fun validateEntityKeys(values: Map<String, Any?>) {
        for (key in entityKeyFields) {
            if (!values.containsKey(key)) {
                throw MalformedRecordException("missing entity key field '$key'")
            }
            val v = values[key]
            if (v == null || (v is String && v.isBlank())) {
                throw MalformedRecordException("entity key field '$key' is null or blank")
            }
        }
    }
}
