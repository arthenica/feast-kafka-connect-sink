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

import org.slf4j.LoggerFactory
import java.lang.management.ManagementFactory
import java.util.*
import java.util.concurrent.atomic.AtomicLong
import javax.management.MXBean
import javax.management.ObjectName

/**
 * JMX attribute surface for a sink task. Getter names are distinct from the [FeastSinkMetrics]
 * mutators so a single class can implement both without a Kotlin name clash.
 */
@MXBean
interface FeastSinkMetricsMXBean {
    fun getRecordsReceived(): Long
    fun getRecordsPushed(): Long
    fun getRecordsMalformed(): Long
    fun getBatchesPushed(): Long
    fun getPushRetries(): Long
    fun getPushFailures(): Long
    fun getPushLatencyAvgMs(): Double
    fun getPushLatencyMaxMs(): Long
    fun getBufferedRecords(): Long
    fun getLastPushTimestamp(): Long
}

/**
 * [FeastSinkMetrics] that publishes counters and gauges as a JMX MBean under
 * `com.arthenica.kafka.feastconnect.sink:type=task,connector=<name>,task=<id>`.
 */
class JmxFeastSinkMetrics(connectorName: String, taskId: String) :
    FeastSinkMetrics, FeastSinkMetricsMXBean {

    private val received = AtomicLong()
    private val pushed = AtomicLong()
    private val malformed = AtomicLong()
    private val batches = AtomicLong()
    private val retries = AtomicLong()
    private val failures = AtomicLong()
    private val latencySum = AtomicLong()
    private val latencyCount = AtomicLong()
    private val latencyMax = AtomicLong()
    private val buffered = AtomicLong()
    private val lastPush = AtomicLong()

    private val server = ManagementFactory.getPlatformMBeanServer()
    private val objectName = buildObjectName(connectorName, taskId)

    init {
        if (server.isRegistered(objectName)) server.unregisterMBean(objectName)
        server.registerMBean(this, objectName)
        log.info("Registered metrics MBean {}", objectName)
    }

    override fun recordsReceived(count: Int) {
        received.addAndGet(count.toLong())
    }

    override fun recordsPushed(count: Int) {
        pushed.addAndGet(count.toLong())
    }

    override fun recordsMalformed(count: Int) {
        malformed.addAndGet(count.toLong())
    }

    override fun batchPushed() {
        batches.incrementAndGet()
        lastPush.set(System.currentTimeMillis())
    }

    override fun pushRetry() {
        retries.incrementAndGet()
    }

    override fun pushFailure() {
        failures.incrementAndGet()
    }

    override fun recordPushLatency(millis: Long) {
        latencySum.addAndGet(millis)
        latencyCount.incrementAndGet()
        latencyMax.updateAndGet { current -> maxOf(current, millis) }
    }

    override fun setBufferedRecords(count: Int) {
        buffered.set(count.toLong())
    }

    override fun getRecordsReceived(): Long = received.get()
    override fun getRecordsPushed(): Long = pushed.get()
    override fun getRecordsMalformed(): Long = malformed.get()
    override fun getBatchesPushed(): Long = batches.get()
    override fun getPushRetries(): Long = retries.get()
    override fun getPushFailures(): Long = failures.get()
    override fun getPushLatencyAvgMs(): Double {
        val count = latencyCount.get()
        return if (count == 0L) 0.0 else latencySum.get().toDouble() / count
    }

    override fun getPushLatencyMaxMs(): Long = latencyMax.get()
    override fun getBufferedRecords(): Long = buffered.get()
    override fun getLastPushTimestamp(): Long = lastPush.get()

    override fun close() {
        if (server.isRegistered(objectName)) {
            server.unregisterMBean(objectName)
            log.info("Unregistered metrics MBean {}", objectName)
        }
    }

    companion object {
        private const val DOMAIN = "com.arthenica.kafka.feastconnect.sink"
        private val log = LoggerFactory.getLogger(JmxFeastSinkMetrics::class.java)

        private fun buildObjectName(connectorName: String, taskId: String): ObjectName {
            val properties = Hashtable<String, String>()
            properties["type"] = "task"
            properties["connector"] = quoteIfNeeded(connectorName)
            properties["task"] = quoteIfNeeded(taskId)
            return ObjectName(DOMAIN, properties)
        }

        private fun quoteIfNeeded(value: String): String =
            if (value.any { it in ":\",=*?" }) ObjectName.quote(value) else value
    }
}
