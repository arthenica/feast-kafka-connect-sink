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
import com.github.tomakehurst.wiremock.stubbing.Scenario.STARTED
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test

/** Existing HTTP and broker round-trip scenarios exercised through a real Connect worker. */
@Tag("integration")
class KafkaConnectWorkerIntegrationTest : KafkaConnectWorkerTestSupport() {
    private fun row(id: String, fare: Double = 18.4) = mapOf<String, Any?>(
        "trip_id" to id,
        "event_timestamp" to "2024-01-01T00:13:42Z",
        "fare_amount" to fare,
    )

    @Test
    fun `events flow from Kafka through the worker in bounded column oriented batches`() {
        val connector = newConnector("round-trip")
        feast.stubFor(pushStub(connector).willReturn(aResponse().withStatus(200)))
        produceJson(connector, listOf(row("t1", 10.0), row("t2", 20.0), row("t3", 30.0)))
        register(connector, mapOf("batch.size" to "2", "linger.ms" to "60000"))

        // The first two rows fill a size-triggered batch; the worker's commit flushes the last.
        awaitCommitted(connector, 3)

        val requests = pushRequests(connector)
        assertThat(requests).hasSize(2)
        assertThat(requests.map { mapper.readTree(it.bodyAsString).path("df").path("trip_id").size() })
            .containsExactlyInAnyOrder(2, 1)
        for (request in requests) {
            val body = mapper.readTree(request.bodyAsString)
            assertThat(body.path("push_source_name").asText()).isEqualTo(connector.pushSource)
            assertThat(body.path("to").asText()).isEqualTo("online")
        }
        val rows = pushedRows(connector)
        assertThat(rows.map { it.getValue("trip_id").asText() }).containsExactlyInAnyOrder("t1", "t2", "t3")
        val byId = rows.associateBy { it.getValue("trip_id").asText() }
        for ((id, fare) in listOf("t1" to 10.0, "t2" to 20.0, "t3" to 30.0)) {
            assertThat(byId.getValue(id).getValue("fare_amount").asDouble()).isEqualTo(fare)
            assertThat(byId.getValue(id).getValue("event_timestamp").asText()).isEqualTo("2024-01-01T00:13:42Z")
        }
        assertDlqSize(connector, 0)
    }

    @Test
    fun `worker retries a transient Feast failure and commits after recovery`() {
        val connector = newConnector("retry")
        feast.stubFor(
            pushStub(connector).inScenario(connector.name).whenScenarioStateIs(STARTED)
                .willReturn(aResponse().withStatus(503)).willSetStateTo("recovered"),
        )
        feast.stubFor(
            pushStub(connector).inScenario(connector.name).whenScenarioStateIs("recovered")
                .willReturn(aResponse().withStatus(200)),
        )
        produceJson(connector, listOf(row("retry-trip")))
        register(connector)

        awaitCommitted(connector, 1)

        val requests = pushRequests(connector)
        assertThat(requests).hasSize(2)
        assertThat(requests.map { mapper.readTree(it.bodyAsString) }).allMatch { it == mapper.readTree(requests[0].bodyAsString) }
        assertThat(pushedRows(connector).map { it.getValue("trip_id").asText() })
            .containsExactly("retry-trip", "retry-trip")
        assertDlqSize(connector, 0)
    }

    @Test
    fun `worker writes a permanently rejected batch to the Kafka DLQ and commits its offsets`() {
        val connector = newConnector("rejected")
        feast.stubFor(pushStub(connector).willReturn(aResponse().withStatus(400).withBody("schema mismatch")))
        val events = listOf(row("rejected-1"), row("rejected-2"))
        produceJson(connector, events)
        register(connector, mapOf("linger.ms" to "60000"))

        // This partial batch is rejected during the worker's preCommit flush.
        awaitCommitted(connector, 2)

        assertThat(pushRequests(connector)).hasSize(1)
        assertDlqSize(connector, 2)
        val records = readDlq(connector, 2)
        assertThat(records.map { it.key() }).containsExactly("0", "1")
        assertThat(records.map { mapper.readTree(it.value()) }).containsExactlyElementsOf(events.map(mapper::valueToTree))
        assertThat(records.map {
            String(it.headers().lastHeader("__connect.errors.offset").value(), Charsets.UTF_8)
        }).containsExactly("0", "1")
    }

    @Test
    fun `worker sends the configured bearer token to Feast`() {
        val connector = newConnector("bearer")
        feast.stubFor(pushStub(connector).willReturn(aResponse().withStatus(200)))
        produceJson(connector, listOf(row("authenticated-trip")))
        register(connector, mapOf("auth.type" to "bearer", "auth.bearer.token" to "test-token"))

        awaitCommitted(connector, 1)

        val request = pushRequests(connector).single()
        assertThat(request.getHeader("Authorization")).isEqualTo("Bearer test-token")
        assertThat(pushedRows(connector).single().getValue("trip_id").asText()).isEqualTo("authenticated-trip")
        assertDlqSize(connector, 0)
    }

    @Test
    fun `worker isolates a malformed record and pushes the remaining records`() {
        val connector = newConnector("malformed")
        feast.stubFor(pushStub(connector).willReturn(aResponse().withStatus(200)))
        val malformed = mapOf<String, Any?>("trip_id" to "bad-trip", "fare_amount" to 99.0)
        produceJson(connector, listOf(row("good-1"), malformed, row("good-2")))
        register(connector)

        awaitCommitted(connector, 3)

        assertThat(pushedRows(connector).map { it.getValue("trip_id").asText() })
            .containsExactlyInAnyOrder("good-1", "good-2")
        assertDlqSize(connector, 1)
        val record = readDlq(connector, 1).single()
        assertThat(record.key()).isEqualTo("1")
        assertThat(mapper.readTree(record.value())).isEqualTo(mapper.valueToTree(malformed))
    }
}
