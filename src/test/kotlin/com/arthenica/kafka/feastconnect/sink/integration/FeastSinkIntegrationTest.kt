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

import com.arthenica.kafka.feastconnect.sink.batching.BatchBuffer
import com.arthenica.kafka.feastconnect.sink.config.FeastSinkConfig
import com.arthenica.kafka.feastconnect.sink.connector.FeastSinkTask
import com.arthenica.kafka.feastconnect.sink.error.DlqReporter
import com.arthenica.kafka.feastconnect.sink.feast.FeastHttpClient
import com.arthenica.kafka.feastconnect.sink.feast.FeastPushPayloadBuilder
import com.arthenica.kafka.feastconnect.sink.feast.RetryingFeastClient
import com.arthenica.kafka.feastconnect.sink.metrics.NoOpFeastSinkMetrics
import com.arthenica.kafka.feastconnect.sink.serialization.RecordConverter
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.github.tomakehurst.wiremock.WireMockServer
import com.github.tomakehurst.wiremock.client.WireMock.aResponse
import com.github.tomakehurst.wiremock.client.WireMock.equalTo
import com.github.tomakehurst.wiremock.client.WireMock.matchingJsonPath
import com.github.tomakehurst.wiremock.client.WireMock.post
import com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor
import com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo
import com.github.tomakehurst.wiremock.core.WireMockConfiguration.options
import com.github.tomakehurst.wiremock.stubbing.Scenario.STARTED
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.connect.sink.ErrantRecordReporter
import org.apache.kafka.connect.sink.SinkRecord
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Future

/**
 * Integration test of the full push path: FeastSinkTask -> RetryingFeastClient -> FeastHttpClient
 * -> real HTTP -> a mock Feast server (WireMock). No Docker required.
 */
@Tag("integration")
class FeastSinkIntegrationTest {

    private lateinit var server: WireMockServer

    private class CollectingReporter : ErrantRecordReporter {
        val reported = mutableListOf<Pair<SinkRecord, Throwable>>()
        override fun report(record: SinkRecord, error: Throwable): Future<Void> {
            reported.add(record to error)
            return CompletableFuture.completedFuture(null)
        }
    }

    @BeforeEach
    fun setUp() {
        server = WireMockServer(options().dynamicPort())
        server.start()
    }

    @AfterEach
    fun tearDown() {
        if (server.isRunning) server.stop()
    }

    private fun config(extra: Map<String, String> = emptyMap()): FeastSinkConfig =
        FeastSinkConfig(
            buildMap {
                put(FeastSinkConfig.FEAST_URL, "http://localhost:${server.port()}")
                put(FeastSinkConfig.FEAST_PUSH_SOURCE_NAME, "taxi_trips_push_source")
                put(FeastSinkConfig.ENTITY_KEY_FIELDS, "trip_id")
                put(FeastSinkConfig.MAX_RETRIES, "3")
                put(FeastSinkConfig.RETRY_BACKOFF_MS, "1")
                putAll(extra)
            },
        )

    private fun task(cfg: FeastSinkConfig, reporter: ErrantRecordReporter): FeastSinkTask {
        val mapper = jacksonObjectMapper()
        val http = FeastHttpClient(cfg.feastUrl, cfg.authType, cfg.bearerToken, cfg.requestTimeout, mapper)
        val client = RetryingFeastClient(http, cfg.maxRetries, cfg.retryBackoffMs, NoOpFeastSinkMetrics, sleeper = {})
        return FeastSinkTask().apply {
            setupComponents(
                config = cfg,
                client = client,
                converter = RecordConverter(cfg.eventTimestampField, cfg.entityKeyFields, mapper),
                payloadBuilder = FeastPushPayloadBuilder(),
                buffer = BatchBuffer(cfg.batchSize, cfg.lingerMs),
                metrics = NoOpFeastSinkMetrics,
                dlq = DlqReporter(reporter, addContextHeaders = true),
            )
        }
    }

    private fun record(offset: Long, tripId: String) =
        SinkRecord(
            "taxi-trips", 0, null, null, null,
            linkedMapOf<String, Any?>(
                "trip_id" to tripId,
                "event_timestamp" to "2024-01-01T00:13:42Z",
                "fare_amount" to 18.4,
            ),
            offset,
        )

    private fun preCommitOffsets(next: Long) =
        mutableMapOf(TopicPartition("taxi-trips", 0) to OffsetAndMetadata(next))

    @Test
    fun `pushes a batch to the mock Feast server`() {
        server.stubFor(post(urlEqualTo("/push")).willReturn(aResponse().withStatus(200)))
        val reporter = CollectingReporter()
        val task = task(config(), reporter)

        task.put(mutableListOf(record(0, "a"), record(1, "b")))
        task.preCommit(preCommitOffsets(2))

        server.verify(
            postRequestedFor(urlEqualTo("/push"))
                .withRequestBody(matchingJsonPath("$.push_source_name", equalTo("taxi_trips_push_source")))
                .withRequestBody(matchingJsonPath("$.to", equalTo("online")))
                .withRequestBody(matchingJsonPath("$.df.trip_id[0]", equalTo("a")))
                .withRequestBody(matchingJsonPath("$.df.trip_id[1]", equalTo("b"))),
        )
        assertThat(reporter.reported).isEmpty()
    }

    @Test
    fun `retries a transient failure then succeeds`() {
        server.stubFor(
            post(urlEqualTo("/push")).inScenario("retry").whenScenarioStateIs(STARTED)
                .willReturn(aResponse().withStatus(503)).willSetStateTo("recovered"),
        )
        server.stubFor(
            post(urlEqualTo("/push")).inScenario("retry").whenScenarioStateIs("recovered")
                .willReturn(aResponse().withStatus(200)),
        )
        val task = task(config(), CollectingReporter())

        task.put(mutableListOf(record(0, "a")))
        task.preCommit(preCommitOffsets(1))

        server.verify(2, postRequestedFor(urlEqualTo("/push")))
    }

    @Test
    fun `routes a non-retriable failure to the dead letter reporter`() {
        server.stubFor(
            post(urlEqualTo("/push")).willReturn(aResponse().withStatus(400).withBody("schema mismatch")),
        )
        val reporter = CollectingReporter()
        val task = task(config(mapOf(FeastSinkConfig.BATCH_SIZE to "2")), reporter)

        task.put(mutableListOf(record(0, "a"), record(1, "b")))

        assertThat(reporter.reported).hasSize(2)
        assertThat(reporter.reported.map { it.first.kafkaOffset() }).containsExactly(0L, 1L)
    }

    @Test
    fun `sends the bearer token header`() {
        server.stubFor(post(urlEqualTo("/push")).willReturn(aResponse().withStatus(200)))
        val cfg = config(
            mapOf(FeastSinkConfig.AUTH_TYPE to "bearer", FeastSinkConfig.AUTH_BEARER_TOKEN to "s3cr3t"),
        )
        val task = task(cfg, CollectingReporter())

        task.put(mutableListOf(record(0, "a")))
        task.preCommit(preCommitOffsets(1))

        server.verify(
            postRequestedFor(urlEqualTo("/push")).withHeader("Authorization", equalTo("Bearer s3cr3t")),
        )
    }
}
