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

import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import org.apache.kafka.connect.errors.ConnectException
import org.apache.kafka.connect.sink.ErrantRecordReporter
import org.apache.kafka.connect.sink.SinkRecord
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.util.concurrent.CancellationException
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Future

class DlqReporterTest {

    private fun record() = SinkRecord("taxi-trips", 0, null, null, null, mapOf("a" to 1), 5L)

    private fun headerValue(record: SinkRecord, key: String): Any? =
        record.headers().lastWithName(key)?.value()

    @Test
    fun `reports with context headers when enabled`() {
        val reporter = mockk<ErrantRecordReporter>(relaxed = true)
        val record = record()
        val error = IllegalStateException("boom")

        DlqReporter(reporter, addContextHeaders = true).report(record, ErrorStage.VALIDATE, error, "taxi_src")

        verify { reporter.report(record, error) }
        assertThat(headerValue(record, DlqReporter.HEADER_STAGE)).isEqualTo("VALIDATE")
        assertThat(headerValue(record, DlqReporter.HEADER_CLASS)).isEqualTo("java.lang.IllegalStateException")
        assertThat(headerValue(record, DlqReporter.HEADER_MESSAGE)).isEqualTo("boom")
        assertThat(headerValue(record, DlqReporter.HEADER_PUSH_SOURCE)).isEqualTo("taxi_src")
    }

    @Test
    fun `reports without headers when disabled`() {
        val reporter = mockk<ErrantRecordReporter>(relaxed = true)
        val record = record()

        DlqReporter(reporter, addContextHeaders = false).report(record, ErrorStage.PUSH, RuntimeException("x"), "s")

        verify { reporter.report(record, any()) }
        assertThat(record.headers().lastWithName(DlqReporter.HEADER_STAGE)).isNull()
    }

    @Test
    fun `does not throw when no reporter is available`() {
        val record = record()
        val dlq = DlqReporter(null, addContextHeaders = true)

        dlq.report(record, ErrorStage.CONVERT, RuntimeException("x"), null)
        dlq.awaitPending()

        assertThat(headerValue(record, DlqReporter.HEADER_STAGE)).isEqualTo("CONVERT")
    }

    @Test
    fun `acknowledged writes are removed from pending reports`() {
        val write = mockk<Future<Void>>()
        every { write.get() } returns null
        val dlq = DlqReporter(ErrantRecordReporter { _, _ -> write }, addContextHeaders = false)
        dlq.report(record(), ErrorStage.PUSH, RuntimeException("x"), "s")

        dlq.awaitPending()
        dlq.awaitPending()

        verify(exactly = 1) { write.get() }
    }

    @Test
    fun `cancelled writes keep blocking commits`() {
        val write = CompletableFuture<Void>().apply { cancel(false) }
        val dlq = DlqReporter(ErrantRecordReporter { _, _ -> write }, addContextHeaders = false)
        dlq.report(record(), ErrorStage.PUSH, RuntimeException("x"), "s")

        repeat(2) {
            assertThatThrownBy { dlq.awaitPending() }
                .isInstanceOf(ConnectException::class.java)
                .hasCauseInstanceOf(CancellationException::class.java)
        }
    }

    @Test
    fun `interrupted waits preserve the interrupt flag and pending write`() {
        val write = mockk<Future<Void>>()
        every { write.get() } throws InterruptedException("stopping")
        val dlq = DlqReporter(ErrantRecordReporter { _, _ -> write }, addContextHeaders = false)
        dlq.report(record(), ErrorStage.PUSH, RuntimeException("x"), "s")

        try {
            assertThatThrownBy { dlq.awaitPending() }
                .isInstanceOf(ConnectException::class.java)
                .hasCauseInstanceOf(InterruptedException::class.java)
            assertThat(Thread.currentThread().isInterrupted).isTrue()
        } finally {
            Thread.interrupted()
        }

        every { write.get() } returns null
        dlq.awaitPending()
        verify(exactly = 2) { write.get() }
    }
}
