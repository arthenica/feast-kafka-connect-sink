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

package com.arthenica.kafka.feastconnect.sink.error

import org.apache.kafka.connect.errors.ConnectException
import org.apache.kafka.connect.sink.ErrantRecordReporter
import org.apache.kafka.connect.sink.SinkRecord
import org.slf4j.LoggerFactory
import java.util.concurrent.CancellationException
import java.util.concurrent.ExecutionException
import java.util.concurrent.Future

/**
 * Routes failed records to the Kafka Connect dead-letter queue via the worker's
 * [ErrantRecordReporter] (KIP-610). When context headers are enabled, diagnostic `__feast_*`
 * headers are attached to the record before it is reported.
 *
 * If the worker provides no reporter (DLQ not configured / older runtime), the record is logged
 * at ERROR rather than silently dropped.
 */
class DlqReporter(
    private val reporter: ErrantRecordReporter?,
    private val addContextHeaders: Boolean,
) {
    private val pending = ArrayDeque<Future<Void>>()

    fun report(record: SinkRecord, stage: ErrorStage, error: Throwable, pushSource: String?) {
        if (addContextHeaders) {
            record.headers().addString(HEADER_STAGE, stage.name)
            record.headers().addString(HEADER_CLASS, error.javaClass.name)
            record.headers().addString(HEADER_MESSAGE, (error.message ?: "").take(MAX_MESSAGE_LENGTH))
            if (pushSource != null) record.headers().addString(HEADER_PUSH_SOURCE, pushSource)
        }

        if (reporter != null) {
            pending.addLast(reporter.report(record, error))
        } else {
            log.error(
                "No DLQ reporter configured; record dropped topic={} partition={} offset={} stage={}: {}",
                record.topic(), record.kafkaPartition(), record.kafkaOffset(), stage, error.message,
            )
        }
    }

    /**
     * Waits for all reported records, including reports made during the pre-commit flush.
     * Failed or interrupted writes stay pending so a later commit cannot skip them.
     * Called on the task thread, like [report].
     */
    fun awaitPending() {
        while (pending.isNotEmpty()) {
            try {
                pending.first().get()
            } catch (e: InterruptedException) {
                Thread.currentThread().interrupt()
                throw ConnectException("Interrupted while waiting for DLQ writes", e)
            } catch (e: ExecutionException) {
                throw ConnectException("Failed to write record to DLQ", e.cause ?: e)
            } catch (e: CancellationException) {
                throw ConnectException("DLQ write was cancelled", e)
            }
            pending.removeFirst()
        }
    }

    companion object {
        const val HEADER_STAGE = "__feast_error_stage"
        const val HEADER_CLASS = "__feast_error_class"
        const val HEADER_MESSAGE = "__feast_error_message"
        const val HEADER_PUSH_SOURCE = "__feast_push_source"
        private const val MAX_MESSAGE_LENGTH = 512
        private val log = LoggerFactory.getLogger(DlqReporter::class.java)
    }
}
