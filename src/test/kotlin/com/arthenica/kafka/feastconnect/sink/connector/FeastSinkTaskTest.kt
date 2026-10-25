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

package com.arthenica.kafka.feastconnect.sink.connector

import com.arthenica.kafka.feastconnect.sink.batching.BatchBuffer
import com.arthenica.kafka.feastconnect.sink.config.FeastSinkConfig
import com.arthenica.kafka.feastconnect.sink.error.DlqReporter
import com.arthenica.kafka.feastconnect.sink.error.ErrorStage
import com.arthenica.kafka.feastconnect.sink.feast.*
import com.arthenica.kafka.feastconnect.sink.metrics.FeastSinkMetrics
import com.arthenica.kafka.feastconnect.sink.serialization.RecordConverter
import com.arthenica.kafka.feastconnect.sink.serialization.RegisteredSchemaProvider
import com.arthenica.kafka.feastconnect.sink.serialization.SchemaRegistryException
import com.arthenica.kafka.feastconnect.sink.serialization.SchemaRegistryRecordDecoder
import com.fasterxml.jackson.databind.ObjectMapper
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.connect.errors.ConnectException
import org.apache.kafka.connect.errors.RetriableException
import org.apache.kafka.connect.sink.ErrantRecordReporter
import org.apache.kafka.connect.sink.SinkRecord
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.io.IOException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

class FeastSinkTaskTest {

    private val mapper = ObjectMapper()
    private val pushed = mutableListOf<PushRequest>()
    private val client: FeastClient = mockk()
    private val dlq: DlqReporter = mockk(relaxed = true)
    private val metrics: FeastSinkMetrics = mockk(relaxed = true)

    private fun config(extra: Map<String, String> = emptyMap()): FeastSinkConfig =
        FeastSinkConfig(
            buildMap {
                put(FeastSinkConfig.FEAST_URL, "http://feast:6566")
                put(FeastSinkConfig.FEAST_PUSH_SOURCE_NAME, "taxi_src")
                put(FeastSinkConfig.ENTITY_KEY_FIELDS, "trip_id")
                putAll(extra)
            },
        )

    private fun newTask(
        cfg: FeastSinkConfig = config(),
        converter: RecordConverter = RecordConverter(cfg.eventTimestampField, cfg.entityKeyFields, mapper),
        dlq: DlqReporter = this.dlq,
    ): FeastSinkTask =
        FeastSinkTask().apply {
            setupComponents(
                config = cfg,
                client = client,
                converter = converter,
                payloadBuilder = FeastPushPayloadBuilder(),
                buffer = BatchBuffer(cfg.batchSize, cfg.lingerMs),
                metrics = metrics,
                dlq = dlq,
            )
        }

    private fun capturePushes() {
        every { client.push(any()) } answers { pushed.add(firstArg()) }
    }

    private fun record(offset: Long, tripId: String?, topic: String = "taxi-trips") =
        SinkRecord(
            topic, 0, null, null, null,
            buildMap<String, Any?> {
                if (tripId != null) put("trip_id", tripId)
                put("event_timestamp", "2024-01-01T00:13:42Z")
                put("fare_amount", 1.0)
            },
            offset,
        )

    private fun offsets(vararg pairs: Pair<TopicPartition, Long>) =
        pairs.associate { it.first to OffsetAndMetadata(it.second) }.toMutableMap()

    private fun schemaRegistryFailureConverter(
        cfg: FeastSinkConfig,
        exception: SchemaRegistryException
    ): RecordConverter =
        RecordConverter(
            cfg.eventTimestampField,
            cfg.entityKeyFields,
            mapper,
            schemaRegistryDecoder = SchemaRegistryRecordDecoder(
                schemaProvider = RegisteredSchemaProvider { throw exception },
                mapper = mapper,
            ),
        )

    @Test
    fun `buffers below batch size and flushes on preCommit`() {
        val task = newTask()
        capturePushes()
        val tp = TopicPartition("taxi-trips", 0)

        task.put(mutableListOf(record(0, "a"), record(1, "b")))
        verify(exactly = 0) { client.push(any()) }

        val result = task.preCommit(offsets(tp to 2L))

        assertThat(pushed).hasSize(1)
        assertThat(pushed[0].pushSourceName).isEqualTo("taxi_src")
        assertThat(pushed[0].df["trip_id"]).containsExactly("a", "b")
        assertThat(result[tp]!!.offset()).isEqualTo(2L)
    }

    @Test
    fun `pushes immediately when batch size is reached`() {
        val task = newTask(config(mapOf(FeastSinkConfig.BATCH_SIZE to "2")))
        capturePushes()

        task.put(mutableListOf(record(0, "a"), record(1, "b")))

        verify(exactly = 1) { client.push(any()) }
        assertThat(pushed[0].df["trip_id"]).containsExactly("a", "b")
    }

    @Test
    fun `routes a malformed record to the DLQ and pushes the rest`() {
        val task = newTask(config(mapOf(FeastSinkConfig.BATCH_SIZE to "2")))
        capturePushes()

        task.put(mutableListOf(record(0, "a"), record(1, null)))
        task.preCommit(offsets(TopicPartition("taxi-trips", 0) to 2L))

        verify(exactly = 1) { dlq.report(any(), ErrorStage.VALIDATE, any(), any()) }
        assertThat(pushed).hasSize(1)
        assertThat(pushed[0].df["trip_id"]).containsExactly("a")
    }

    @Test
    fun `routes non retriable schema registry failures to the DLQ`() {
        val cfg = config()
        val converter = schemaRegistryFailureConverter(
            cfg,
            SchemaRegistryException("unknown schema", retriable = false),
        )
        val task = newTask(cfg, converter)
        capturePushes()
        val bytes = byteArrayOf(0, 0, 0, 0, 1)

        task.put(mutableListOf(SinkRecord("taxi-trips", 0, null, null, null, bytes, 0L)))

        verify(exactly = 1) { dlq.report(any(), ErrorStage.CONVERT, any(), "taxi_src") }
        verify(exactly = 0) { client.push(any()) }
    }

    @Test
    fun `throws RetriableException on retriable schema registry failures`() {
        val cfg = config()
        val converter = schemaRegistryFailureConverter(
            cfg,
            SchemaRegistryException("registry down", retriable = true),
        )
        val task = newTask(cfg, converter)
        val bytes = byteArrayOf(0, 0, 0, 0, 1)

        assertThatThrownBy { task.put(mutableListOf(SinkRecord("taxi-trips", 0, null, null, null, bytes, 0L))) }
            .isInstanceOf(RetriableException::class.java)

        verify(exactly = 0) { dlq.report(any(), any(), any(), any()) }
    }

    @Test
    fun `routes the batch to the DLQ on a non-retriable failure without throwing`() {
        val task = newTask(config(mapOf(FeastSinkConfig.BATCH_SIZE to "2")))
        every { client.push(any()) } throws NonRetriableFeastException(400, "bad", "bad request")

        task.put(mutableListOf(record(0, "a"), record(1, "b")))

        verify(exactly = 2) { dlq.report(any(), ErrorStage.PUSH, any(), "taxi_src") }
    }

    @Test
    fun `preCommit throws RetriableException on a persistent transient failure`() {
        val task = newTask()
        every { client.push(any()) } throws RetriableFeastException("feast down")

        task.put(mutableListOf(record(0, "a"), record(1, "b")))

        assertThatThrownBy { task.preCommit(offsets(TopicPartition("taxi-trips", 0) to 2L)) }
            .isInstanceOf(RetriableException::class.java)
    }

    @Test
    fun `preCommit waits for every DLQ write started by its flush`() {
        val writes = List(2) { CompletableFuture<Void>() }
        val reported = CountDownLatch(writes.size)
        val reporter = ErrantRecordReporter { record, _ ->
            writes[record.kafkaOffset().toInt()].also { reported.countDown() }
        }
        val task = newTask(dlq = DlqReporter(reporter, addContextHeaders = true))
        every { client.push(any()) } throws NonRetriableFeastException(400, "bad", "bad request")
        task.put(mutableListOf(record(0, "a"), record(1, "b")))
        val currentOffsets = offsets(TopicPartition("taxi-trips", 0) to 2L)
        val executor = Executors.newSingleThreadExecutor()

        try {
            val commit = executor.submit<Map<TopicPartition, OffsetAndMetadata>> {
                task.preCommit(currentOffsets)
            }

            assertThat(reported.await(5, TimeUnit.SECONDS)).isTrue()
            assertThatThrownBy { commit.get(100, TimeUnit.MILLISECONDS) }
                .isInstanceOf(TimeoutException::class.java)

            writes[0].complete(null)
            assertThatThrownBy { commit.get(100, TimeUnit.MILLISECONDS) }
                .isInstanceOf(TimeoutException::class.java)

            writes[1].complete(null)
            assertThat(commit.get(5, TimeUnit.SECONDS)).isEqualTo(currentOffsets)
            verify(exactly = 1) { client.push(any()) }
        } finally {
            writes.forEach { it.complete(null) }
            executor.shutdownNow()
            executor.awaitTermination(5, TimeUnit.SECONDS)
        }
    }

    @Test
    fun `failed DLQ writes prevent subsequent preCommit calls from returning offsets`() {
        val failure = IOException("DLQ unavailable")
        val write = CompletableFuture.failedFuture<Void>(failure)
        val reporter = ErrantRecordReporter { _, _ -> write }
        val task = newTask(dlq = DlqReporter(reporter, addContextHeaders = true))
        every { client.push(any()) } throws NonRetriableFeastException(400, "bad", "bad request")
        task.put(mutableListOf(record(0, "a")))
        val currentOffsets = offsets(TopicPartition("taxi-trips", 0) to 1L)

        repeat(2) {
            assertThatThrownBy { task.preCommit(currentOffsets) }
                .isInstanceOf(ConnectException::class.java)
                .hasCause(failure)
        }
        verify(exactly = 1) { client.push(any()) }
    }

    @Test
    fun `degraded task throws RetriableException on the next put`() {
        val task = newTask(config(mapOf(FeastSinkConfig.BATCH_SIZE to "2")))
        every { client.push(any()) } throws RetriableFeastException("feast down")

        task.put(mutableListOf(record(0, "a"), record(1, "b"))) // size-flush fails -> degraded, no throw

        assertThatThrownBy { task.put(mutableListOf(record(2, "c"))) }
            .isInstanceOf(RetriableException::class.java)
    }

    @Test
    fun `pushes a separate request per push source`() {
        val task = newTask(
            config(
                mapOf(
                    FeastSinkConfig.TOPIC_PUSH_SOURCE_MAPPING to "taxi-a:src_a,taxi-b:src_b",
                    FeastSinkConfig.BATCH_SIZE to "10",
                ),
            ),
        )
        capturePushes()

        task.put(mutableListOf(record(0, "a", topic = "taxi-a"), record(0, "b", topic = "taxi-b")))
        task.preCommit(mutableMapOf())

        assertThat(pushed.map { it.pushSourceName }).containsExactlyInAnyOrder("src_a", "src_b")
    }
}
