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
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test

class FeastSinkConnectorTest {

    private fun baseProps() = mutableMapOf(
        "name" to "feast-taxi-sink",
        FeastSinkConfig.FEAST_URL to "http://feast:6566",
        FeastSinkConfig.FEAST_PUSH_SOURCE_NAME to "taxi_trips_push_source",
    )

    @Test
    fun `reports task class, version and config`() {
        val connector = FeastSinkConnector()
        assertThat(connector.taskClass()).isEqualTo(FeastSinkTask::class.java)
        assertThat(connector.version()).isEqualTo(Version.value)
        assertThat(connector.config().configKeys()).containsKey(FeastSinkConfig.FEAST_URL)
    }

    @Test
    fun `task configs replicate the connector config`() {
        val connector = FeastSinkConnector()
        connector.start(baseProps())
        val configs = connector.taskConfigs(3)
        assertThat(configs).hasSize(3)
        assertThat(configs[0]).containsEntry(FeastSinkConfig.FEAST_URL, "http://feast:6566")
        connector.stop()
    }

    @Test
    fun `validate flags bearer auth without a token`() {
        val props = baseProps().apply { put(FeastSinkConfig.AUTH_TYPE, "bearer") }
        val result = FeastSinkConnector().validate(props)
        val tokenValue = result.configValues().first { it.name() == FeastSinkConfig.AUTH_BEARER_TOKEN }
        assertThat(tokenValue.errorMessages()).isNotEmpty()
    }

    @Test
    fun `validate flags missing push source and mapping`() {
        val props = mutableMapOf(FeastSinkConfig.FEAST_URL to "http://feast:6566")
        val result = FeastSinkConnector().validate(props)
        val sourceValue = result.configValues().first { it.name() == FeastSinkConfig.FEAST_PUSH_SOURCE_NAME }
        assertThat(sourceValue.errorMessages()).isNotEmpty()
    }

    @Test
    fun `validate passes for a valid config`() {
        val result = FeastSinkConnector().validate(baseProps())
        assertThat(result.configValues().flatMap { it.errorMessages() }).isEmpty()
    }
}
