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

package com.arthenica.kafka.feastconnect.sink.integration

import com.github.tomakehurst.wiremock.client.WireMock.aResponse
import org.apache.kafka.connect.data.Schema
import org.apache.kafka.connect.data.SchemaBuilder
import org.apache.kafka.connect.data.Struct
import org.apache.kafka.connect.data.Timestamp
import org.apache.kafka.connect.json.JsonConverter
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import java.time.Instant
import java.util.Date

/**
 * Schemaful JsonConverter reconstructs Java Date values for Kafka Connect's built-in Timestamp
 * type, as supplied by Confluent's AvroConverter, without requiring Confluent converter jars.
 */
@Tag("integration")
class SchemafulTimestampIntegrationTest : KafkaConnectWorkerTestSupport() {
    @Test
    fun `Kafka Connect built-in timestamps pass through a real worker without reaching the DLQ`() {
        for (field in listOf("event_timestamp", "observed_at")) {
            verifyScenario(field)
        }
    }

    private fun verifyScenario(field: String) {
        val connector = newConnector("timestamps-$field")
        feast.stubFor(pushStub(connector).willReturn(aResponse().withStatus(200)))
        val timestamps = listOf(
            "2024-01-01T00:13:42.123Z",
            "1970-01-01T00:00:00Z",
            "1969-12-31T23:59:59.999Z",
            "2024-01-01T05:43:42.123+05:30", // String timestamps retain their textual representation.
        )
        JsonConverter().use { converter ->
            converter.configure(mapOf("schemas.enable" to true), false)
            val events = timestamps.mapIndexed { index, text ->
                val usesBuiltInTimestamp = index < 3
                val schema = SchemaBuilder.struct()
                    .field("trip_id", Schema.STRING_SCHEMA)
                    .field(field, if (usesBuiltInTimestamp) Timestamp.builder().optional().build() else Schema.STRING_SCHEMA)
                    .field("processed_at", Timestamp.SCHEMA)
                    .field("missing_timestamp", Timestamp.builder().optional().build())
                    .field("fare_amount", Schema.FLOAT64_SCHEMA)
                    .build()
                val value = Struct(schema)
                    .put("trip_id", "$field-$index")
                    .put(field, if (usesBuiltInTimestamp) Date.from(Instant.parse(text)) else text)
                    .put("processed_at", Date.from(Instant.parse("2024-01-02T00:00:00.456Z")))
                    .put("fare_amount", 18.4 + index)
                converter.fromConnectData(connector.topic, schema, value)
            }
            produce(connector, events)
        }
        register(connector, mapOf("event.timestamp.field" to field, "value.converter.schemas.enable" to "true"))
        awaitCommitted(connector, timestamps.size.toLong())

        val rows = pushedRows(connector).associateBy { it.getValue("trip_id").asText() }
        assertThat(rows.keys).containsExactlyInAnyOrderElementsOf(timestamps.indices.map { "$field-$it" })
        for ((index, text) in timestamps.withIndex()) {
            val row = rows.getValue("$field-$index")
            assertThat(row.getValue(field).asText()).isEqualTo(text)
            assertThat(row.getValue("processed_at").asText()).isEqualTo("2024-01-02T00:00:00.456Z")
            assertThat(row.getValue("missing_timestamp").isNull).isTrue()
            assertThat(row.getValue("fare_amount").asDouble()).isEqualTo(18.4 + index)
        }
        assertDlqSize(connector, 0)
    }
}
