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

import com.arthenica.kafka.feastconnect.sink.config.FeastSinkConfig
import org.apache.kafka.common.config.Config
import org.apache.kafka.common.config.ConfigDef
import org.apache.kafka.connect.connector.Task
import org.apache.kafka.connect.sink.SinkConnector
import org.slf4j.LoggerFactory

/**
 * Kafka Connect sink connector that pushes feature events to Feast push sources.
 *
 * Every task receives the same configuration; partition assignment is handled by the framework.
 * Cross-field configuration rules are enforced in [validate] so misconfiguration fails fast at
 * the Connect REST API rather than at runtime.
 */
class FeastSinkConnector : SinkConnector() {

    private lateinit var configProps: Map<String, String>

    override fun version(): String = Version.value

    override fun taskClass(): Class<out Task> = FeastSinkTask::class.java

    override fun config(): ConfigDef = FeastSinkConfig.CONFIG_DEF

    override fun start(props: MutableMap<String, String>) {
        configProps = HashMap(props)
        log.info("Starting FeastSinkConnector version {}", version())
    }

    override fun taskConfigs(maxTasks: Int): List<Map<String, String>> =
        List(maxTasks) { HashMap(configProps) }

    override fun stop() {
        log.info("Stopping FeastSinkConnector")
    }

    override fun validate(connectorConfigs: MutableMap<String, String>): Config {
        val config = super.validate(connectorConfigs)
        val hasPerKeyErrors = config.configValues().any { it.errorMessages().isNotEmpty() }
        if (!hasPerKeyErrors) {
            try {
                val parsed = FeastSinkConfig(connectorConfigs)
                val crossErrors = FeastSinkConfig.crossFieldErrors(parsed)
                if (crossErrors.isNotEmpty()) {
                    val byName = config.configValues().associateBy { it.name() }
                    crossErrors.forEach { (key, message) -> byName[key]?.addErrorMessage(message) }
                }
            } catch (e: Exception) {
                log.debug("Skipping cross-field validation due to base parse error: {}", e.message)
            }
        }
        return config
    }

    companion object {
        private val log = LoggerFactory.getLogger(FeastSinkConnector::class.java)
    }
}
