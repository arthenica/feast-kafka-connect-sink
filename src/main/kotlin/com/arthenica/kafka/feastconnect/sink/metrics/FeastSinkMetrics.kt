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

package com.arthenica.kafka.feastconnect.sink.metrics

/**
 * Operational counters and gauges for a single sink task. Implementations may export to JMX.
 */
interface FeastSinkMetrics : AutoCloseable {
    fun recordsReceived(count: Int)
    fun recordsPushed(count: Int)
    fun recordsMalformed(count: Int)
    fun batchPushed()
    fun pushRetry()
    fun pushFailure()
    fun recordPushLatency(millis: Long)
    fun setBufferedRecords(count: Int)
    override fun close()
}

/** A no-op implementation, useful as a safe default and in tests that don't assert metrics. */
object NoOpFeastSinkMetrics : FeastSinkMetrics {
    override fun recordsReceived(count: Int) {}
    override fun recordsPushed(count: Int) {}
    override fun recordsMalformed(count: Int) {}
    override fun batchPushed() {}
    override fun pushRetry() {}
    override fun pushFailure() {}
    override fun recordPushLatency(millis: Long) {}
    override fun setBufferedRecords(count: Int) {}
    override fun close() {}
}
