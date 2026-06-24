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

import io.mockk.mockk
import io.mockk.verify
import org.apache.kafka.connect.sink.ErrantRecordReporter
import org.apache.kafka.connect.sink.SinkRecord
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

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

        DlqReporter(null, addContextHeaders = true).report(record, ErrorStage.CONVERT, RuntimeException("x"), null)

        assertThat(headerValue(record, DlqReporter.HEADER_STAGE)).isEqualTo("CONVERT")
    }
}
