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
import com.arthenica.kafka.feastconnect.sink.batching.BufferedRecord
import com.arthenica.kafka.feastconnect.sink.batching.ReadyBatch
import com.arthenica.kafka.feastconnect.sink.config.FeastSinkConfig
import com.arthenica.kafka.feastconnect.sink.config.PushMode
import com.arthenica.kafka.feastconnect.sink.error.DlqReporter
import com.arthenica.kafka.feastconnect.sink.error.ErrorStage
import com.arthenica.kafka.feastconnect.sink.feast.*
import com.arthenica.kafka.feastconnect.sink.metrics.FeastSinkMetrics
import com.arthenica.kafka.feastconnect.sink.metrics.JmxFeastSinkMetrics
import com.arthenica.kafka.feastconnect.sink.serialization.MalformedRecordException
import com.arthenica.kafka.feastconnect.sink.serialization.RecordConverter
import com.arthenica.kafka.feastconnect.sink.serialization.SchemaRegistryClient
import com.arthenica.kafka.feastconnect.sink.serialization.SchemaRegistryException
import com.arthenica.kafka.feastconnect.sink.serialization.SchemaRegistryRecordDecoder
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.connect.errors.ConnectException
import org.apache.kafka.connect.errors.RetriableException
import org.apache.kafka.connect.sink.ErrantRecordReporter
import org.apache.kafka.connect.sink.SinkRecord
import org.apache.kafka.connect.sink.SinkTask
import org.slf4j.LoggerFactory
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

/**
 * Orchestrates the sink lifecycle.
 *
 * `put` converts and validates records (routing malformed ones to the DLQ), buffers the valid
 * ones per push source, and best-effort flushes ready batches. A transient Feast failure puts the
 * task into a degraded state: the batch is returned to the buffer and the next `put` throws
 * [RetriableException] to pause consumption until Feast recovers. `preCommit` is the durability
 * barrier — it drains and pushes everything, and only then are offsets eligible to commit, giving
 * at-least-once delivery with no record loss.
 */
class FeastSinkTask : SinkTask() {

    private lateinit var config: FeastSinkConfig
    private lateinit var client: FeastClient
    private lateinit var converter: RecordConverter
    private lateinit var payloadBuilder: FeastPushPayloadBuilder
    private lateinit var buffer: BatchBuffer
    private lateinit var metrics: FeastSinkMetrics
    private lateinit var dlq: DlqReporter
    private lateinit var pushMode: PushMode

    @Volatile
    private var degraded = false

    override fun version(): String = Version.value

    override fun start(props: MutableMap<String, String>) {
        val cfg = FeastSinkConfig(props)
        val mapper = jacksonObjectMapper()
        val connectorName = props["name"] ?: "feast-sink"
        val taskId = nextTaskId(connectorName).toString()

        val httpClient = FeastHttpClient(
            cfg.feastUrl, cfg.authType, cfg.bearerToken, cfg.requestTimeout, mapper,
        )
        val taskMetrics = JmxFeastSinkMetrics(connectorName, taskId)
        val retryingClient = RetryingFeastClient(httpClient, cfg.maxRetries, cfg.retryBackoffMs, taskMetrics)

        val schemaRegistryDecoder = cfg.schemaRegistryUrl?.let {
            SchemaRegistryRecordDecoder(
                schemaProvider = SchemaRegistryClient(
                    schemaRegistryUrl = it,
                    requestTimeout = cfg.schemaRegistryRequestTimeout,
                    maxCacheSize = cfg.schemaRegistryCacheSize,
                    mapper = mapper,
                ),
                mapper = mapper,
                maxParsedSchemas = cfg.schemaRegistryCacheSize,
            )
        }

        setupComponents(
            config = cfg,
            client = retryingClient,
            converter = RecordConverter(
                cfg.eventTimestampField,
                cfg.entityKeyFields,
                mapper,
                schemaRegistryDecoder = schemaRegistryDecoder,
            ),
            payloadBuilder = FeastPushPayloadBuilder(),
            buffer = BatchBuffer(cfg.batchSize, cfg.lingerMs),
            metrics = taskMetrics,
            dlq = DlqReporter(resolveReporter(), cfg.dlqContextHeadersEnable),
        )

        log.info(
            "Started FeastSinkTask connector={} task={} feastUrl={} pushMode={} batchSize={} lingerMs={}",
            connectorName, taskId, cfg.feastUrl, cfg.pushMode, cfg.batchSize, cfg.lingerMs,
        )
    }

    /** Wires collaborators directly; the test seam that bypasses real I/O. */
    internal fun setupComponents(
        config: FeastSinkConfig,
        client: FeastClient,
        converter: RecordConverter,
        payloadBuilder: FeastPushPayloadBuilder,
        buffer: BatchBuffer,
        metrics: FeastSinkMetrics,
        dlq: DlqReporter,
    ) {
        this.config = config
        this.client = client
        this.converter = converter
        this.payloadBuilder = payloadBuilder
        this.buffer = buffer
        this.metrics = metrics
        this.dlq = dlq
        this.pushMode = config.pushMode
        this.degraded = false
    }

    override fun put(records: MutableCollection<SinkRecord>) {
        if (degraded) {
            flushReady()
            if (degraded) {
                throw RetriableException("Feast unavailable; pausing consumption until it recovers")
            }
        }

        if (records.isNotEmpty()) {
            metrics.recordsReceived(records.size)
            for (record in records) {
                val pushSource = config.resolvePushSource(record.topic())
                if (pushSource == null) {
                    dlq.report(
                        record, ErrorStage.CONVERT,
                        ConnectException("No push source configured for topic '${record.topic()}'"), null,
                    )
                    metrics.recordsMalformed(1)
                    continue
                }
                val row = try {
                    converter.convert(record)
                } catch (e: SchemaRegistryException) {
                    if (e.retriable) {
                        throw RetriableException(
                            "Schema Registry unavailable; pausing consumption until it recovers",
                            e
                        )
                    }
                    dlq.report(record, ErrorStage.CONVERT, e, pushSource)
                    metrics.recordsMalformed(1)
                    continue
                } catch (e: MalformedRecordException) {
                    dlq.report(record, ErrorStage.VALIDATE, e, pushSource)
                    metrics.recordsMalformed(1)
                    continue
                }
                buffer.add(pushSource, BufferedRecord(record, row))
            }
        }

        flushReady()
        metrics.setBufferedRecords(buffer.bufferedCount())
    }

    override fun preCommit(
        currentOffsets: MutableMap<TopicPartition, OffsetAndMetadata>,
    ): MutableMap<TopicPartition, OffsetAndMetadata> {
        pushAllOrThrow()
        // Connect waits for existing reports before preCommit; the flush can report more.
        dlq.awaitPending()
        metrics.setBufferedRecords(buffer.bufferedCount())
        return currentOffsets
    }

    override fun stop() {
        if (::buffer.isInitialized) pushAllBestEffort()
        if (::client.isInitialized) runCatching { client.close() }
        if (::metrics.isInitialized) runCatching { metrics.close() }
        log.info("Stopped FeastSinkTask")
    }

    private fun flushReady() {
        val ready = buffer.drainReady()
        for ((index, batch) in ready.withIndex()) {
            if (!tryPushBatch(batch)) {
                rebuffer(ready, index)
                return
            }
        }
        metrics.setBufferedRecords(buffer.bufferedCount())
    }

    private fun pushAllOrThrow() {
        val all = buffer.drainAll()
        for ((index, batch) in all.withIndex()) {
            if (!tryPushBatch(batch)) {
                rebuffer(all, index)
                throw RetriableException("Feast unavailable while flushing before commit; will retry")
            }
        }
    }

    private fun pushAllBestEffort() {
        val all = buffer.drainAll()
        for ((index, batch) in all.withIndex()) {
            if (!tryPushBatch(batch)) {
                rebuffer(all, index)
                return
            }
        }
    }

    /** Returns the unprocessed tail of [batches] (from [fromIndex]) to the buffer, in order. */
    private fun rebuffer(batches: List<ReadyBatch>, fromIndex: Int) {
        for (index in batches.size - 1 downTo fromIndex) {
            buffer.prepend(batches[index].pushSource, batches[index].records)
        }
    }

    /** Pushes one batch. Returns true if delivered or routed to the DLQ; false on transient failure. */
    private fun tryPushBatch(batch: ReadyBatch): Boolean {
        val request = payloadBuilder.build(batch.pushSource, batch.records.map { it.row }, pushMode)
        val startNanos = System.nanoTime()
        try {
            client.push(request)
        } catch (e: NonRetriableFeastException) {
            log.error(
                "Permanent Feast failure for push source {} status={}; routing {} record(s) to DLQ: {}",
                batch.pushSource, e.statusCode, batch.records.size, e.message,
            )
            metrics.pushFailure()
            batch.records.forEach { dlq.report(it.record, ErrorStage.PUSH, e, batch.pushSource) }
            metrics.recordsMalformed(batch.records.size)
            degraded = false
            return true
        } catch (e: RetriableFeastException) {
            log.warn("Transient Feast failure for push source {}; will retry later: {}", batch.pushSource, e.message)
            metrics.pushFailure()
            degraded = true
            return false
        }
        val elapsedMs = (System.nanoTime() - startNanos) / 1_000_000
        metrics.recordPushLatency(elapsedMs)
        metrics.batchPushed()
        metrics.recordsPushed(batch.records.size)
        degraded = false
        log.debug("Pushed {} record(s) to push source {} in {} ms", batch.records.size, batch.pushSource, elapsedMs)
        return true
    }

    private fun resolveReporter(): ErrantRecordReporter? =
        try {
            context.errantRecordReporter()
        } catch (e: NoSuchMethodError) {
            null
        } catch (e: NoClassDefFoundError) {
            null
        }

    companion object {
        private val log = LoggerFactory.getLogger(FeastSinkTask::class.java)
        private val taskCounters = ConcurrentHashMap<String, AtomicInteger>()

        private fun nextTaskId(connector: String): Int =
            taskCounters.computeIfAbsent(connector) { AtomicInteger() }.getAndIncrement()
    }
}
