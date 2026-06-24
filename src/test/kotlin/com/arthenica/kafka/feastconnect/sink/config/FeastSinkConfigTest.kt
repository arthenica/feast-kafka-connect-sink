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

package com.arthenica.kafka.feastconnect.sink.config

import org.apache.kafka.common.config.ConfigDef
import org.apache.kafka.common.config.ConfigException
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

class FeastSinkConfigTest {

    private fun minimalProps(extra: Map<String, String> = emptyMap()): Map<String, String> =
        buildMap {
            put(FeastSinkConfig.FEAST_URL, "http://feast:6566")
            put(FeastSinkConfig.FEAST_PUSH_SOURCE_NAME, "taxi_trips_push_source")
            putAll(extra)
        }

    @Test
    fun `exposes typed defaults`() {
        val config = FeastSinkConfig(minimalProps())
        assertThat(config.feastUrl).isEqualTo("http://feast:6566")
        assertThat(config.defaultPushSource).isEqualTo("taxi_trips_push_source")
        assertThat(config.pushMode).isEqualTo(PushMode.ONLINE)
        assertThat(config.authType).isEqualTo(AuthType.NONE)
        assertThat(config.bearerToken).isNull()
        assertThat(config.requestTimeout.toMillis()).isEqualTo(30000)
        assertThat(config.batchSize).isEqualTo(500)
        assertThat(config.lingerMs).isEqualTo(1000)
        assertThat(config.maxRetries).isEqualTo(5)
        assertThat(config.retryBackoffMs).isEqualTo(1000)
        assertThat(config.eventTimestampField).isEqualTo("event_timestamp")
        assertThat(config.entityKeyFields).isEmpty()
        assertThat(config.schemaRegistryUrl).isNull()
        assertThat(config.schemaRegistryRequestTimeout.toMillis()).isEqualTo(10000)
        assertThat(config.schemaRegistryCacheSize).isEqualTo(1000)
        assertThat(config.dlqContextHeadersEnable).isTrue()
    }

    @Test
    fun `parses entity key list with trimming`() {
        val config = FeastSinkConfig(minimalProps(mapOf(FeastSinkConfig.ENTITY_KEY_FIELDS to "trip_id, vendor_id")))
        assertThat(config.entityKeyFields).containsExactly("trip_id", "vendor_id")
    }

    @Test
    fun `bearer token is a masked password type`() {
        val config = FeastSinkConfig(
            minimalProps(
                mapOf(
                    FeastSinkConfig.AUTH_TYPE to "bearer",
                    FeastSinkConfig.AUTH_BEARER_TOKEN to "s3cr3t",
                ),
            ),
        )
        assertThat(config.bearerToken).isEqualTo("s3cr3t")
        assertThat(FeastSinkConfig.CONFIG_DEF.configKeys()[FeastSinkConfig.AUTH_BEARER_TOKEN]!!.type)
            .isEqualTo(ConfigDef.Type.PASSWORD)
    }

    @Test
    fun `exposes schema registry settings`() {
        val config = FeastSinkConfig(
            minimalProps(
                mapOf(
                    FeastSinkConfig.SCHEMA_REGISTRY_URL to "http://schema-registry:8081",
                    FeastSinkConfig.SCHEMA_REGISTRY_REQUEST_TIMEOUT_MS to "2500",
                    FeastSinkConfig.SCHEMA_REGISTRY_CACHE_SIZE to "25",
                ),
            ),
        )
        assertThat(config.schemaRegistryUrl).isEqualTo("http://schema-registry:8081")
        assertThat(config.schemaRegistryRequestTimeout.toMillis()).isEqualTo(2500)
        assertThat(config.schemaRegistryCacheSize).isEqualTo(25)
    }

    @Test
    fun `resolves push source from mapping then default`() {
        val config = FeastSinkConfig(
            minimalProps(mapOf(FeastSinkConfig.TOPIC_PUSH_SOURCE_MAPPING to "taxi-trips:taxi_src")),
        )
        assertThat(config.resolvePushSource("taxi-trips")).isEqualTo("taxi_src")
        assertThat(config.resolvePushSource("other")).isEqualTo("taxi_trips_push_source")
    }

    @Test
    fun `rejects invalid push mode`() {
        assertThatThrownBy { FeastSinkConfig(minimalProps(mapOf(FeastSinkConfig.FEAST_PUSH_MODE to "bad"))) }
            .isInstanceOf(ConfigException::class.java)
    }

    @Test
    fun `rejects non positive batch size`() {
        assertThatThrownBy { FeastSinkConfig(minimalProps(mapOf(FeastSinkConfig.BATCH_SIZE to "0"))) }
            .isInstanceOf(ConfigException::class.java)
    }

    @Test
    fun `rejects non http url`() {
        assertThatThrownBy { FeastSinkConfig(minimalProps(mapOf(FeastSinkConfig.FEAST_URL to "ftp://x"))) }
            .isInstanceOf(ConfigException::class.java)
    }

    @Test
    fun `rejects non http schema registry url`() {
        assertThatThrownBy {
            FeastSinkConfig(minimalProps(mapOf(FeastSinkConfig.SCHEMA_REGISTRY_URL to "ftp://schema-registry")))
        }
            .isInstanceOf(ConfigException::class.java)
    }

    @Test
    fun `cross field validation flags bearer without token`() {
        val config = FeastSinkConfig(minimalProps(mapOf(FeastSinkConfig.AUTH_TYPE to "bearer")))
        val errors = FeastSinkConfig.crossFieldErrors(config)
        assertThat(errors).containsKey(FeastSinkConfig.AUTH_BEARER_TOKEN)
    }

    @Test
    fun `cross field validation flags missing push source and mapping`() {
        val props = mapOf(FeastSinkConfig.FEAST_URL to "http://feast:6566")
        val config = FeastSinkConfig(props)
        val errors = FeastSinkConfig.crossFieldErrors(config)
        assertThat(errors).containsKey(FeastSinkConfig.FEAST_PUSH_SOURCE_NAME)
    }

    @Test
    fun `valid config has no cross field errors`() {
        val config = FeastSinkConfig(minimalProps())
        assertThat(FeastSinkConfig.crossFieldErrors(config)).isEmpty()
    }
}
