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

package com.arthenica.kafka.feastconnect.sink.batching

import com.arthenica.kafka.feastconnect.sink.serialization.FeatureRow
import org.apache.kafka.connect.sink.SinkRecord
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.time.Clock
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset

private class TestClock(var nowMs: Long) : Clock() {
    override fun instant(): Instant = Instant.ofEpochMilli(nowMs)
    override fun getZone(): ZoneId = ZoneOffset.UTC
    override fun withZone(zone: ZoneId?): Clock = this
}

class BatchBufferTest {

    private val clock = TestClock(1_000)

    private fun item(id: Int): BufferedRecord {
        val record = SinkRecord("taxi-trips", 0, null, null, null, mapOf("id" to id), id.toLong())
        return BufferedRecord(record, FeatureRow(mapOf("id" to id)))
    }

    private fun ids(batch: ReadyBatch) = batch.records.map { it.row.values["id"] }

    @Test
    fun `does not drain below batch size`() {
        val buffer = BatchBuffer(batchSize = 3, lingerMs = 1_000, clock = clock)
        buffer.add("s", item(1))
        buffer.add("s", item(2))
        assertThat(buffer.drainReady()).isEmpty()
        assertThat(buffer.bufferedCount()).isEqualTo(2)
    }

    @Test
    fun `drains a full batch in FIFO order`() {
        val buffer = BatchBuffer(3, 1_000, clock)
        (1..3).forEach { buffer.add("s", item(it)) }
        val ready = buffer.drainReady()
        assertThat(ready).hasSize(1)
        assertThat(ready[0].pushSource).isEqualTo("s")
        assertThat(ids(ready[0])).containsExactly(1, 2, 3)
        assertThat(buffer.isEmpty()).isTrue()
    }

    @Test
    fun `splits an oversized burst into batch-sized chunks`() {
        val buffer = BatchBuffer(2, 1_000, clock)
        (1..5).forEach { buffer.add("s", item(it)) }
        val ready = buffer.drainReady()
        assertThat(ready.map { ids(it) }).containsExactly(listOf(1, 2), listOf(3, 4))
        assertThat(buffer.bufferedCount()).isEqualTo(1)
    }

    @Test
    fun `drains a partial batch once linger elapses`() {
        val buffer = BatchBuffer(10, 1_000, clock)
        buffer.add("s", item(1))
        buffer.add("s", item(2))
        assertThat(buffer.drainReady()).isEmpty()
        clock.nowMs += 1_000
        val ready = buffer.drainReady()
        assertThat(ready).hasSize(1)
        assertThat(ids(ready[0])).containsExactly(1, 2)
        assertThat(buffer.isEmpty()).isTrue()
    }

    @Test
    fun `keeps push sources independent`() {
        val buffer = BatchBuffer(2, 1_000, clock)
        buffer.add("a", item(1))
        buffer.add("b", item(2))
        buffer.add("b", item(3))
        val ready = buffer.drainReady()
        assertThat(ready).hasSize(1)
        assertThat(ready[0].pushSource).isEqualTo("b")
        assertThat(buffer.bufferedCount()).isEqualTo(1)
    }

    @Test
    fun `drainAll empties and chunks by batch size`() {
        val buffer = BatchBuffer(2, 1_000, clock)
        (1..3).forEach { buffer.add("s", item(it)) }
        val all = buffer.drainAll()
        assertThat(all.map { ids(it) }).containsExactly(listOf(1, 2), listOf(3))
        assertThat(buffer.isEmpty()).isTrue()
    }
}
