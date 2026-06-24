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
import com.github.tomakehurst.wiremock.client.WireMock.containing
import com.github.tomakehurst.wiremock.client.WireMock.matchingJsonPath
import com.github.tomakehurst.wiremock.client.WireMock.post
import com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor
import com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo
import com.github.tomakehurst.wiremock.core.WireMockConfiguration.options
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.apache.kafka.connect.sink.ErrantRecordReporter
import org.apache.kafka.connect.sink.SinkRecord
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.testcontainers.DockerClientFactory
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.utility.DockerImageName
import java.time.Duration
import java.util.*
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Future

/**
 * Proves the broker round-trip: events produced to a real Kafka topic (Testcontainers) are
 * consumed, bridged into the sink task, and pushed to a mock Feast server (WireMock).
 *
 * Skipped automatically when Docker is unavailable.
 */
@Tag("integration")
class KafkaRoundTripIntegrationTest {

    companion object {
        private const val TOPIC = "taxi-trips"
        private var dockerAvailable = false
        private lateinit var kafka: KafkaContainer

        @JvmStatic
        @BeforeAll
        fun startKafka() {
            dockerAvailable = DockerClientFactory.instance().isDockerAvailable
            assumeTrue(dockerAvailable, "Docker not available; skipping Kafka round-trip test")
            kafka = KafkaContainer(DockerImageName.parse("apache/kafka-native:4.3.0"))
            kafka.start()
        }

        @JvmStatic
        @AfterAll
        fun stopKafka() {
            if (dockerAvailable && ::kafka.isInitialized) kafka.stop()
        }
    }

    private class CollectingReporter : ErrantRecordReporter {
        override fun report(record: SinkRecord, error: Throwable): Future<Void> =
            CompletableFuture.completedFuture(null)
    }

    private fun produce(events: List<Pair<String, String>>) {
        val props = Properties().apply {
            put("bootstrap.servers", kafka.bootstrapServers)
        }
        KafkaProducer(props, StringSerializer(), StringSerializer()).use { producer ->
            events.forEach { (key, value) ->
                producer.send(ProducerRecord(TOPIC, key, value)).get()
            }
            producer.flush()
        }
    }

    private fun consumeAsSinkRecords(expected: Int): List<SinkRecord> {
        val props = Properties().apply {
            put("bootstrap.servers", kafka.bootstrapServers)
            put("group.id", "feast-it-${System.nanoTime()}")
            put("auto.offset.reset", "earliest")
        }
        val records = mutableListOf<SinkRecord>()
        KafkaConsumer(props, StringDeserializer(), StringDeserializer()).use { consumer ->
            consumer.subscribe(listOf(TOPIC))
            val deadline = System.currentTimeMillis() + 30_000
            while (records.size < expected && System.currentTimeMillis() < deadline) {
                for (record in consumer.poll(Duration.ofMillis(500))) {
                    records.add(
                        SinkRecord(
                            record.topic(), record.partition(), null, record.key(), null,
                            record.value(), record.offset(),
                        ),
                    )
                }
            }
        }
        return records
    }

    private fun buildTask(feastUrl: String, reporter: ErrantRecordReporter): FeastSinkTask {
        val cfg = FeastSinkConfig(
            mapOf(
                FeastSinkConfig.FEAST_URL to feastUrl,
                FeastSinkConfig.FEAST_PUSH_SOURCE_NAME to "taxi_trips_push_source",
                FeastSinkConfig.ENTITY_KEY_FIELDS to "trip_id",
            ),
        )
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

    @Test
    fun `events flow from kafka through the task into feast`() {
        val feast = WireMockServer(options().dynamicPort())
        feast.start()
        try {
            feast.stubFor(post(urlEqualTo("/push")).willReturn(aResponse().withStatus(200)))

            produce(
                listOf(
                    "t1" to """{"trip_id":"t1","event_timestamp":"2024-01-01T00:13:42Z","fare_amount":10.0}""",
                    "t2" to """{"trip_id":"t2","event_timestamp":"2024-01-01T00:14:00Z","fare_amount":20.0}""",
                    "t3" to """{"trip_id":"t3","event_timestamp":"2024-01-01T00:15:00Z","fare_amount":30.0}""",
                ),
            )

            val sinkRecords = consumeAsSinkRecords(expected = 3)
            val task = buildTask("http://localhost:${feast.port()}", CollectingReporter())
            task.put(sinkRecords.toMutableList())
            task.preCommit(mutableMapOf(TopicPartition(TOPIC, 0) to OffsetAndMetadata(3)))

            feast.verify(
                postRequestedFor(urlEqualTo("/push"))
                    .withRequestBody(matchingJsonPath("$.push_source_name"))
                    .withRequestBody(containing("t1"))
                    .withRequestBody(containing("t3")),
            )
        } finally {
            feast.stop()
        }
    }
}
