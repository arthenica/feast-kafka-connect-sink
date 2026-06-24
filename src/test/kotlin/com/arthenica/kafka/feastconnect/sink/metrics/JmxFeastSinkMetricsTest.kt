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

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import java.lang.management.ManagementFactory
import javax.management.ObjectName

class JmxFeastSinkMetricsTest {

    private val server = ManagementFactory.getPlatformMBeanServer()

    private fun name(connector: String, task: String) =
        ObjectName("com.arthenica.kafka.feastconnect.sink:type=task,connector=$connector,task=$task")

    @Test
    fun `registers an mbean and accumulates counters`() {
        val metrics = JmxFeastSinkMetrics("conn", "0")
        try {
            metrics.recordsReceived(3)
            metrics.recordsReceived(3)
            val objectName = name("conn", "0")
            assertThat(server.isRegistered(objectName)).isTrue()
            assertThat(server.getAttribute(objectName, "RecordsReceived")).isEqualTo(6L)
        } finally {
            metrics.close()
        }
    }

    @Test
    fun `tracks latency average and maximum`() {
        val metrics = JmxFeastSinkMetrics("conn", "1")
        try {
            metrics.recordPushLatency(10)
            metrics.recordPushLatency(30)
            val objectName = name("conn", "1")
            assertThat(server.getAttribute(objectName, "PushLatencyAvgMs")).isEqualTo(20.0)
            assertThat(server.getAttribute(objectName, "PushLatencyMaxMs")).isEqualTo(30L)
        } finally {
            metrics.close()
        }
    }

    @Test
    fun `exposes the buffered records gauge`() {
        val metrics = JmxFeastSinkMetrics("conn", "2")
        try {
            metrics.setBufferedRecords(42)
            assertThat(server.getAttribute(name("conn", "2"), "BufferedRecords")).isEqualTo(42L)
        } finally {
            metrics.close()
        }
    }

    @Test
    fun `close unregisters the mbean`() {
        val metrics = JmxFeastSinkMetrics("conn", "3")
        val objectName = name("conn", "3")
        assertThat(server.isRegistered(objectName)).isTrue()
        metrics.close()
        assertThat(server.isRegistered(objectName)).isFalse()
    }
}
