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
import com.google.protobuf.Descriptors
import com.google.protobuf.DynamicMessage
import org.apache.avro.Schema.Parser
import org.apache.avro.generic.GenericDatumWriter
import org.apache.avro.generic.GenericRecord
import org.apache.avro.io.EncoderFactory
import org.apache.kafka.connect.data.Schema
import org.apache.kafka.connect.data.SchemaBuilder
import org.apache.kafka.connect.data.Struct
import org.apache.kafka.connect.data.Timestamp
import org.apache.kafka.connect.sink.SinkRecord
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.io.ByteArrayOutputStream
import java.time.Instant
import java.util.Date

class RecordConverterTest {

    private val mapper = ObjectMapper()

    private fun converter(entityKeys: List<String> = listOf("trip_id")) =
        RecordConverter("event_timestamp", entityKeys, mapper)

    private fun record(value: Any?, schema: Schema? = null) =
        SinkRecord("taxi-trips", 0, null, null, schema, value, 0L)

    private fun schemaRegistryConverter(schemaById: Map<Int, RegisteredSchema>) =
        RecordConverter(
            "event_timestamp",
            listOf("trip_id"),
            mapper,
            schemaRegistryDecoder = SchemaRegistryRecordDecoder(
                schemaProvider = RegisteredSchemaProvider { schemaId -> schemaById.getValue(schemaId) },
                mapper = mapper,
            ),
        )

    private fun framedBytes(schemaId: Int, payload: ByteArray): ByteArray {
        val out = ByteArrayOutputStream()
        out.write(0)
        out.write(
            byteArrayOf(
                (schemaId ushr 24).toByte(),
                (schemaId ushr 16).toByte(),
                (schemaId ushr 8).toByte(),
                schemaId.toByte(),
            ),
        )
        out.write(payload)
        return out.toByteArray()
    }

    private fun protobufBytes(
        schemaId: Int,
        protoSchema: String,
        messageIndex: Int = 0,
        dependencies: Array<Descriptors.FileDescriptor> = emptyArray(),
        configure: (Descriptors.Descriptor, DynamicMessage.Builder) -> Unit,
    ): ByteArray {
        val file = ProtoSchemaParser().parse(protoSchema, "test-$schemaId.proto")
        val descriptor = Descriptors.FileDescriptor.buildFrom(
            file,
            if (dependencies.isNotEmpty()) {
                dependencies
            } else if (file.dependencyList.contains("google/protobuf/timestamp.proto")) {
                arrayOf(com.google.protobuf.TimestampProto.getDescriptor())
            } else {
                emptyArray()
            },
        ).messageTypes[messageIndex]
        val builder = DynamicMessage.newBuilder(descriptor)
        configure(descriptor, builder)
        val out = ByteArrayOutputStream()
        out.write(0)
        out.write(builder.build().toByteArray())
        return framedBytes(schemaId, out.toByteArray())
    }

    private fun protobufFileDescriptor(fileName: String, protoSchema: String): Descriptors.FileDescriptor =
        Descriptors.FileDescriptor.buildFrom(ProtoSchemaParser().parse(protoSchema, fileName), emptyArray())

    private fun avroBytes(
        schemaId: Int,
        schema: org.apache.avro.Schema,
        configure: (GenericRecord) -> Unit
    ): ByteArray {
        val genericRecord = org.apache.avro.generic.GenericData.Record(schema)
        configure(genericRecord)
        val out = ByteArrayOutputStream()
        val encoder = EncoderFactory.get().binaryEncoder(out, null)
        GenericDatumWriter<GenericRecord>(schema).write(genericRecord, encoder)
        encoder.flush()
        return framedBytes(schemaId, out.toByteArray())
    }

    @Test
    fun `converts schemaless map preserving values`() {
        val map = linkedMapOf<String, Any?>(
            "trip_id" to "t1",
            "event_timestamp" to "2024-01-01T00:13:42Z",
            "fare_amount" to 18.4,
        )
        val row = converter().convert(record(map))
        assertThat(row.values)
            .containsEntry("trip_id", "t1")
            .containsEntry("event_timestamp", "2024-01-01T00:13:42Z")
            .containsEntry("fare_amount", 18.4)
    }

    @Test
    fun `parses json string value`() {
        val json = """{"trip_id":"t1","event_timestamp":"2024-01-01T00:13:42Z","fare_amount":18.4}"""
        val row = converter().convert(record(json, Schema.STRING_SCHEMA))
        assertThat(row.values["trip_id"]).isEqualTo("t1")
        assertThat(row.values["fare_amount"]).isEqualTo(18.4)
    }

    @Test
    fun `reads struct fields`() {
        val schema = SchemaBuilder.struct()
            .field("trip_id", Schema.STRING_SCHEMA)
            .field("event_timestamp", Schema.STRING_SCHEMA)
            .field("fare_amount", Schema.FLOAT64_SCHEMA)
            .build()
        val struct = Struct(schema)
            .put("trip_id", "t1")
            .put("event_timestamp", "2024-01-01T00:13:42Z")
            .put("fare_amount", 18.4)
        val row = converter().convert(record(struct, schema))
        assertThat(row.values["trip_id"]).isEqualTo("t1")
        assertThat(row.values["fare_amount"]).isEqualTo(18.4)
    }

    @Test
    fun `normalizes Kafka Connect built-in timestamps to UTC ISO strings`() {
        val schema = SchemaBuilder.struct()
            .field("trip_id", Schema.STRING_SCHEMA)
            .field("event_timestamp", Timestamp.SCHEMA)
            .field("fare_amount", Schema.FLOAT64_SCHEMA)
            .build()
        for (text in listOf("2024-01-01T00:13:42.123Z", "1970-01-01T00:00:00Z", "1969-12-31T23:59:59.999Z")) {
            val timestamp = Date.from(Instant.parse(text))
            val struct = Struct(schema)
                .put("trip_id", "t1")
                .put("event_timestamp", timestamp)
                .put("fare_amount", 18.4)

            val row = converter().convert(record(struct, schema))

            assertThat(row.values)
                .containsEntry("event_timestamp", text)
                .containsEntry("fare_amount", 18.4)
            assertThat(struct.get("event_timestamp")).isSameAs(timestamp)
        }
    }

    @Test
    fun `normalizes optional timestamps and a custom event timestamp field`() {
        val optionalTimestamp = Timestamp.builder().optional().build()
        val schema = SchemaBuilder.struct()
            .field("trip_id", Schema.STRING_SCHEMA)
            .field("observed_at", optionalTimestamp)
            .field("processed_at", Timestamp.SCHEMA)
            .field("missing_timestamp", optionalTimestamp)
            .build()
        val struct = Struct(schema)
            .put("trip_id", "t1")
            .put("observed_at", Date.from(Instant.parse("2024-01-01T00:13:42.123Z")))
            .put("processed_at", Date.from(Instant.parse("2024-01-02T00:00:00Z")))

        val row = RecordConverter("observed_at", listOf("trip_id"), mapper).convert(record(struct, schema))

        assertThat(row.values)
            .containsEntry("observed_at", "2024-01-01T00:13:42.123Z")
            .containsEntry("processed_at", "2024-01-02T00:00:00Z")
            .containsEntry("missing_timestamp", null)
    }

    @Test
    fun `still rejects null optional event timestamps`() {
        val schema = SchemaBuilder.struct()
            .field("trip_id", Schema.STRING_SCHEMA)
            .field("event_timestamp", Timestamp.builder().optional().build())
            .build()
        val struct = Struct(schema).put("trip_id", "t1")

        assertThatThrownBy { converter().convert(record(struct, schema)) }
            .isInstanceOf(MalformedRecordException::class.java)
            .hasMessageContaining("is null")
    }

    @Test
    fun `rejects an ordinary int64 as the event timestamp`() {
        val schema = SchemaBuilder.struct()
            .field("trip_id", Schema.STRING_SCHEMA)
            .field("event_timestamp", Schema.INT64_SCHEMA)
            .build()
        val struct = Struct(schema).put("trip_id", "t1").put("event_timestamp", 1704068022123L)

        assertThatThrownBy { converter().convert(record(struct, schema)) }
            .isInstanceOf(MalformedRecordException::class.java)
            .hasMessageContaining("not ISO-8601")
    }

    @Test
    fun `decodes schema registry framed avro bytes`() {
        val avroSchema = Parser().parse(
            """
            {
              "type": "record",
              "name": "Trip",
              "fields": [
                {"name": "trip_id", "type": "string"},
                {"name": "event_timestamp", "type": "string"},
                {"name": "fare_amount", "type": "double"}
              ]
            }
            """.trimIndent(),
        )
        val bytes = avroBytes(17, avroSchema) {
            it.put("trip_id", "t1")
            it.put("event_timestamp", "2024-01-01T00:13:42Z")
            it.put("fare_amount", 18.4)
        }

        val row = schemaRegistryConverter(
            mapOf(17 to RegisteredSchema("AVRO", avroSchema.toString())),
        ).convert(record(bytes, Schema.BYTES_SCHEMA))

        assertThat(row.values)
            .containsEntry("trip_id", "t1")
            .containsEntry("event_timestamp", "2024-01-01T00:13:42Z")
            .containsEntry("fare_amount", 18.4)
    }

    @Test
    fun `normalizes avro timestamp millis to iso string`() {
        val avroSchema = Parser().parse(
            """
            {
              "type": "record",
              "name": "TripWithLogicalTimestamp",
              "fields": [
                {"name": "trip_id", "type": "string"},
                {"name": "event_timestamp", "type": {"type": "long", "logicalType": "timestamp-millis"}}
              ]
            }
            """.trimIndent(),
        )
        val bytes = avroBytes(23, avroSchema) {
            it.put("trip_id", "t1")
            it.put("event_timestamp", 1704068022000L)
        }

        val row = schemaRegistryConverter(
            mapOf(23 to RegisteredSchema("AVRO", avroSchema.toString())),
        ).convert(record(bytes, Schema.BYTES_SCHEMA))

        assertThat(row.values["event_timestamp"]).isEqualTo("2024-01-01T00:13:42Z")
    }

    @Test
    fun `decodes schema registry framed json schema bytes`() {
        val jsonSchema = RegisteredSchema(
            "JSON",
            """
            {
              "type": "object",
              "properties": {
                "trip_id": {"type": "string"},
                "event_timestamp": {"type": "string"},
                "fare_amount": {"type": "number"}
              }
            }
            """.trimIndent(),
        )
        val bytes = framedBytes(
            31,
            """{"trip_id":"t1","event_timestamp":"2024-01-01T00:13:42Z","fare_amount":18.4}"""
                .toByteArray(Charsets.UTF_8),
        )

        val row = schemaRegistryConverter(mapOf(31 to jsonSchema)).convert(record(bytes, Schema.BYTES_SCHEMA))

        assertThat(row.values)
            .containsEntry("trip_id", "t1")
            .containsEntry("event_timestamp", "2024-01-01T00:13:42Z")
            .containsEntry("fare_amount", 18.4)
    }

    @Test
    fun `decodes schema registry framed json schema alias bytes`() {
        val jsonSchema = RegisteredSchema("JSON_SCHEMA", """{"type":"object"}""")
        val bytes = framedBytes(
            33,
            """{"trip_id":"t1","event_timestamp":"2024-01-01T00:13:42Z"}"""
                .toByteArray(Charsets.UTF_8),
        )

        val row = schemaRegistryConverter(mapOf(33 to jsonSchema)).convert(record(bytes, Schema.BYTES_SCHEMA))

        assertThat(row.values)
            .containsEntry("trip_id", "t1")
            .containsEntry("event_timestamp", "2024-01-01T00:13:42Z")
    }

    @Test
    fun `decodes schema registry framed protobuf bytes`() {
        val protoSchema = """
            syntax = "proto3";
            package feast;

            message Trip {
              string trip_id = 1;
              string event_timestamp = 2;
              double fare_amount = 3;
              repeated int32 pickup_ids = 4;
              map<string, double> scores = 5;
              Status status = 6;

              enum Status {
                STATUS_UNKNOWN = 0;
                COMPLETE = 1;
              }
            }
        """.trimIndent()
        val bytes = protobufBytes(41, protoSchema) { descriptor, builder ->
            builder.setField(descriptor.findFieldByName("trip_id"), "t1")
            builder.setField(descriptor.findFieldByName("event_timestamp"), "2024-01-01T00:13:42Z")
            builder.setField(descriptor.findFieldByName("fare_amount"), 18.4)
            builder.addRepeatedField(descriptor.findFieldByName("pickup_ids"), 161)
            builder.addRepeatedField(descriptor.findFieldByName("pickup_ids"), 162)

            val scores = descriptor.findFieldByName("scores")
            val entry = DynamicMessage.newBuilder(scores.messageType)
                .setField(scores.messageType.findFieldByName("key"), "model_a")
                .setField(scores.messageType.findFieldByName("value"), 0.91)
                .build()
            builder.addRepeatedField(scores, entry)
            builder.setField(
                descriptor.findFieldByName("status"),
                descriptor.findFieldByName("status").enumType.findValueByName("COMPLETE"),
            )
        }

        val row = schemaRegistryConverter(
            mapOf(41 to RegisteredSchema("PROTOBUF", protoSchema)),
        ).convert(record(bytes, Schema.BYTES_SCHEMA))

        assertThat(row.values)
            .containsEntry("trip_id", "t1")
            .containsEntry("event_timestamp", "2024-01-01T00:13:42Z")
            .containsEntry("fare_amount", 18.4)
            .containsEntry("pickup_ids", listOf(161, 162))
            .containsEntry("status", "COMPLETE")
        assertThat(row.values["scores"]).isEqualTo(mapOf("model_a" to 0.91))
    }

    @Test
    fun `normalizes protobuf timestamp to iso string`() {
        val protoSchema = """
            syntax = "proto3";
            package feast;

            import "google/protobuf/timestamp.proto";

            message Trip {
              string trip_id = 1;
              google.protobuf.Timestamp event_timestamp = 2;
            }
        """.trimIndent()
        val bytes = protobufBytes(42, protoSchema) { descriptor, builder ->
            val timestamp = descriptor.findFieldByName("event_timestamp")
            val timestampValue = DynamicMessage.newBuilder(timestamp.messageType)
                .setField(timestamp.messageType.findFieldByName("seconds"), 1704068022L)
                .setField(timestamp.messageType.findFieldByName("nanos"), 0)
                .build()
            builder.setField(descriptor.findFieldByName("trip_id"), "t1")
            builder.setField(timestamp, timestampValue)
        }

        val row = schemaRegistryConverter(
            mapOf(42 to RegisteredSchema("PROTOBUF", protoSchema)),
        ).convert(record(bytes, Schema.BYTES_SCHEMA))

        assertThat(row.values["event_timestamp"]).isEqualTo("2024-01-01T00:13:42Z")
    }

    @Test
    fun `decodes schema registry framed protobuf bytes with referenced imports`() {
        val commonSchema = """
            syntax = "proto3";
            package feast;

            message Entity {
              string city = 1;
            }
        """.trimIndent()
        val tripSchema = """
            syntax = "proto3";
            package feast;

            import "common.proto";

            message Trip {
              string trip_id = 1;
              string event_timestamp = 2;
              Entity entity = 3;
            }
        """.trimIndent()
        val commonDescriptor = protobufFileDescriptor("common.proto", commonSchema)
        val bytes = protobufBytes(43, tripSchema, dependencies = arrayOf(commonDescriptor)) { descriptor, builder ->
            val entity = descriptor.findFieldByName("entity")
            val entityValue = DynamicMessage.newBuilder(entity.messageType)
                .setField(entity.messageType.findFieldByName("city"), "istanbul")
                .build()
            builder.setField(descriptor.findFieldByName("trip_id"), "t1")
            builder.setField(descriptor.findFieldByName("event_timestamp"), "2024-01-01T00:13:42Z")
            builder.setField(entity, entityValue)
        }
        val schemaProvider = object : RegisteredSchemaProvider {
            override fun registeredSchemaForId(id: Int): RegisteredSchema =
                RegisteredSchema(
                    "PROTOBUF",
                    tripSchema,
                    listOf(SchemaReference("common.proto", "common-value", 1)),
                )

            override fun registeredSchemaForReference(subject: String, version: Int): RegisteredSchema =
                RegisteredSchema("PROTOBUF", commonSchema)
        }
        val converter = RecordConverter(
            "event_timestamp",
            listOf("trip_id"),
            mapper,
            schemaRegistryDecoder = SchemaRegistryRecordDecoder(schemaProvider, mapper),
        )

        val row = converter.convert(record(bytes, Schema.BYTES_SCHEMA))

        assertThat(row.values["entity"]).isEqualTo(mapOf("city" to "istanbul"))
    }

    @Test
    fun `rejects schema registry framed json schema arrays`() {
        val jsonSchema = RegisteredSchema("JSON", """{"type":"array"}""")
        val bytes = framedBytes(32, """[]""".toByteArray(Charsets.UTF_8))

        assertThatThrownBy {
            schemaRegistryConverter(mapOf(32 to jsonSchema)).convert(record(bytes, Schema.BYTES_SCHEMA))
        }
            .isInstanceOf(MalformedRecordException::class.java)
            .hasMessageContaining("not a JSON object")
    }

    @Test
    fun `accepts timestamp with explicit offset`() {
        val map = mapOf<String, Any?>("trip_id" to "t1", "event_timestamp" to "2024-01-01T00:13:42+02:00")
        val row = converter().convert(record(map))
        assertThat(row.values["event_timestamp"]).isEqualTo("2024-01-01T00:13:42+02:00")
    }

    @Test
    fun `null record value is malformed`() {
        assertThatThrownBy { converter().convert(record(null)) }
            .isInstanceOf(MalformedRecordException::class.java)
    }

    @Test
    fun `JSON null text is malformed even with surrounding whitespace`() {
        for (json in listOf("null", " \nnull\t")) {
            assertThatThrownBy { converter().convert(record(json, Schema.STRING_SCHEMA)) }
                .isInstanceOf(MalformedRecordException::class.java)
                .hasMessageContaining("JSON null")
        }
    }

    @Test
    fun `missing timestamp field is malformed`() {
        val map = mapOf<String, Any?>("trip_id" to "t1")
        assertThatThrownBy { converter().convert(record(map)) }
            .isInstanceOf(MalformedRecordException::class.java)
            .hasMessageContaining("event_timestamp")
    }

    @Test
    fun `unparseable timestamp is malformed`() {
        val map = mapOf<String, Any?>("trip_id" to "t1", "event_timestamp" to "not-a-date")
        assertThatThrownBy { converter().convert(record(map)) }
            .isInstanceOf(MalformedRecordException::class.java)
            .hasMessageContaining("ISO-8601")
    }

    @Test
    fun `null entity key is malformed`() {
        val map = mapOf<String, Any?>("trip_id" to null, "event_timestamp" to "2024-01-01T00:13:42Z")
        assertThatThrownBy { converter().convert(record(map)) }
            .isInstanceOf(MalformedRecordException::class.java)
            .hasMessageContaining("trip_id")
    }

    @Test
    fun `missing entity key field is malformed`() {
        val map = mapOf<String, Any?>("event_timestamp" to "2024-01-01T00:13:42Z")
        assertThatThrownBy { converter().convert(record(map)) }
            .isInstanceOf(MalformedRecordException::class.java)
            .hasMessageContaining("trip_id")
    }

    @Test
    fun `blank json string is malformed`() {
        assertThatThrownBy { converter().convert(record("   ", Schema.STRING_SCHEMA)) }
            .isInstanceOf(MalformedRecordException::class.java)
    }

    @Test
    fun `avro bytes without schema registry configuration are malformed`() {
        assertThatThrownBy { converter().convert(record(byteArrayOf(0, 0, 0, 0, 1), Schema.BYTES_SCHEMA)) }
            .isInstanceOf(MalformedRecordException::class.java)
            .hasMessageContaining("schema.registry.url")
    }

    @Test
    fun `invalid schema registry wire format is malformed`() {
        assertThatThrownBy {
            schemaRegistryConverter(emptyMap()).convert(record(byteArrayOf(1, 2, 3), Schema.BYTES_SCHEMA))
        }
            .isInstanceOf(MalformedRecordException::class.java)
            .hasMessageContaining("wire-format header")
    }

    @Test
    fun `unsupported schema registry schema type is malformed`() {
        val bytes = framedBytes(99, byteArrayOf())

        assertThatThrownBy {
            schemaRegistryConverter(mapOf(99 to RegisteredSchema("THRIFT", "schema"))).convert(
                record(
                    bytes,
                    Schema.BYTES_SCHEMA
                )
            )
        }
            .isInstanceOf(MalformedRecordException::class.java)
            .hasMessageContaining("unsupported schema type")
    }
}
