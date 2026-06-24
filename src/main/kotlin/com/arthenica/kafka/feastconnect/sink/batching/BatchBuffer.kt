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

import java.time.Clock

/** A batch of buffered records targeting one push source, never larger than the configured size. */
data class ReadyBatch(val pushSource: String, val records: List<BufferedRecord>)

/**
 * Buffers converted records per push source and emits batches that are ready to push.
 *
 * A batch is ready when a source reaches [batchSize] (drained in `batchSize` chunks, so a single
 * large `put` yields several bounded batches) or when its oldest record has waited [lingerMs].
 * FIFO order is preserved within each source, so a task never reorders a partition's records.
 */
class BatchBuffer(
    private val batchSize: Int,
    private val lingerMs: Long,
    private val clock: Clock = Clock.systemUTC(),
) {
    private class SourceBuffer {
        val records = ArrayDeque<BufferedRecord>()
        var earliestMs: Long = 0
    }

    private val buffers = LinkedHashMap<String, SourceBuffer>()
    private var total = 0

    fun add(pushSource: String, item: BufferedRecord) {
        val buffer = buffers.getOrPut(pushSource) { SourceBuffer() }
        if (buffer.records.isEmpty()) buffer.earliestMs = clock.millis()
        buffer.records.addLast(item)
        total++
    }

    /** Drains size-complete chunks and linger-expired partials, leaving the rest buffered. */
    fun drainReady(): List<ReadyBatch> {
        val now = clock.millis()
        val ready = ArrayList<ReadyBatch>()
        for ((source, buffer) in buffers) {
            while (buffer.records.size >= batchSize) {
                ready.add(ReadyBatch(source, takeFromFront(buffer, batchSize)))
            }
            if (buffer.records.isNotEmpty() && now - buffer.earliestMs >= lingerMs) {
                ready.add(ReadyBatch(source, takeFromFront(buffer, buffer.records.size)))
            }
        }
        buffers.entries.removeIf { it.value.records.isEmpty() }
        return ready
    }

    /** Drains everything, chunked by [batchSize], and empties the buffer. */
    fun drainAll(): List<ReadyBatch> {
        val all = ArrayList<ReadyBatch>()
        for ((source, buffer) in buffers) {
            while (buffer.records.isNotEmpty()) {
                all.add(ReadyBatch(source, takeFromFront(buffer, minOf(batchSize, buffer.records.size))))
            }
        }
        buffers.clear()
        return all
    }

    /**
     * Re-inserts records at the front of a source in their original order. Used to return a batch
     * to the buffer after a transient push failure so no records are lost.
     */
    fun prepend(pushSource: String, records: List<BufferedRecord>) {
        if (records.isEmpty()) return
        val buffer = buffers.getOrPut(pushSource) { SourceBuffer() }
        for (index in records.indices.reversed()) {
            buffer.records.addFirst(records[index])
        }
        total += records.size
    }

    fun bufferedCount(): Int = total

    fun isEmpty(): Boolean = total == 0

    private fun takeFromFront(buffer: SourceBuffer, count: Int): List<BufferedRecord> {
        val chunk = ArrayList<BufferedRecord>(count)
        repeat(count) { chunk.add(buffer.records.removeFirst()) }
        total -= count
        return chunk
    }
}
