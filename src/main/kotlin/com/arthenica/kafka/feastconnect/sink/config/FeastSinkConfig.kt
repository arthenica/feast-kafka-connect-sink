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

import com.arthenica.kafka.feastconnect.sink.config.FeastSinkConfig.Companion.crossFieldErrors
import org.apache.kafka.common.config.AbstractConfig
import org.apache.kafka.common.config.ConfigDef
import org.apache.kafka.common.config.ConfigException
import java.net.URI
import java.time.Duration

/**
 * Strongly-typed view over the connector configuration, backed by a [ConfigDef].
 *
 * Per-key validation (types, ranges, allowed values, URL/mapping format) is enforced by the
 * [ConfigDef]. Cross-field rules (e.g. bearer auth requires a token) are exposed via
 * [crossFieldErrors] and surfaced by the connector during `validate`.
 */
class FeastSinkConfig(props: Map<String, *>) : AbstractConfig(CONFIG_DEF, props) {

    val feastUrl: String = getString(FEAST_URL)
    val defaultPushSource: String = getString(FEAST_PUSH_SOURCE_NAME)
    val pushMode: PushMode = PushMode.fromConfig(getString(FEAST_PUSH_MODE))
    val authType: AuthType = AuthType.fromConfig(getString(AUTH_TYPE))
    val bearerToken: String? = getPassword(AUTH_BEARER_TOKEN)?.value()
    val requestTimeout: Duration = Duration.ofMillis(getInt(REQUEST_TIMEOUT_MS).toLong())
    val batchSize: Int = getInt(BATCH_SIZE)
    val lingerMs: Long = getLong(LINGER_MS)
    val maxRetries: Int = getInt(MAX_RETRIES)
    val retryBackoffMs: Long = getLong(RETRY_BACKOFF_MS)
    val eventTimestampField: String = getString(EVENT_TIMESTAMP_FIELD)
    val entityKeyFields: List<String> = getList(ENTITY_KEY_FIELDS)
    val schemaRegistryUrl: String? = getString(SCHEMA_REGISTRY_URL).takeIf { it.isNotBlank() }
    val schemaRegistryRequestTimeout: Duration =
        Duration.ofMillis(getInt(SCHEMA_REGISTRY_REQUEST_TIMEOUT_MS).toLong())
    val schemaRegistryCacheSize: Int = getInt(SCHEMA_REGISTRY_CACHE_SIZE)
    val dlqContextHeadersEnable: Boolean = getBoolean(DLQ_CONTEXT_HEADERS_ENABLE)

    private val topicMapping = TopicPushSourceMapping(
        TopicPushSourceMapping.parse(getString(TOPIC_PUSH_SOURCE_MAPPING)),
        defaultPushSource.ifBlank { null },
    )

    /** Resolves the target push source for a topic, or null if none is configured. */
    fun resolvePushSource(topic: String): String? = topicMapping.resolve(topic)

    companion object {
        const val FEAST_URL = "feast.url"
        const val FEAST_PUSH_SOURCE_NAME = "feast.push.source.name"
        const val FEAST_PUSH_MODE = "feast.push.mode"
        const val TOPIC_PUSH_SOURCE_MAPPING = "topic.to.push.source.mapping"
        const val AUTH_TYPE = "auth.type"
        const val AUTH_BEARER_TOKEN = "auth.bearer.token"
        const val REQUEST_TIMEOUT_MS = "request.timeout.ms"
        const val BATCH_SIZE = "batch.size"
        const val LINGER_MS = "linger.ms"
        const val MAX_RETRIES = "max.retries"
        const val RETRY_BACKOFF_MS = "retry.backoff.ms"
        const val EVENT_TIMESTAMP_FIELD = "event.timestamp.field"
        const val ENTITY_KEY_FIELDS = "entity.key.fields"
        const val SCHEMA_REGISTRY_URL = "schema.registry.url"
        const val SCHEMA_REGISTRY_REQUEST_TIMEOUT_MS = "schema.registry.request.timeout.ms"
        const val SCHEMA_REGISTRY_CACHE_SIZE = "schema.registry.cache.size"
        const val DLQ_CONTEXT_HEADERS_ENABLE = "dlq.context.headers.enable"

        private const val GROUP_FEAST = "Feast"
        private const val GROUP_AUTH = "Authentication"
        private const val GROUP_BATCH = "Batching & Retries"
        private const val GROUP_MAPPING = "Mapping"
        private const val GROUP_SCHEMA_REGISTRY = "Schema Registry"
        private const val GROUP_ERRORS = "Error Handling"

        val CONFIG_DEF: ConfigDef = buildConfigDef()

        /**
         * Cross-field validation rules that a single [ConfigDef] entry cannot express.
         *
         * @return map of config key to error message for every violated rule (empty when valid).
         */
        fun crossFieldErrors(config: FeastSinkConfig): Map<String, String> {
            val errors = LinkedHashMap<String, String>()
            if (config.authType == AuthType.BEARER && config.bearerToken.isNullOrBlank()) {
                errors[AUTH_BEARER_TOKEN] = "'$AUTH_BEARER_TOKEN' is required when '$AUTH_TYPE' is 'bearer'"
            }
            val hasDefault = config.defaultPushSource.isNotBlank()
            val hasMapping = TopicPushSourceMapping
                .parse(config.getString(TOPIC_PUSH_SOURCE_MAPPING))
                .isNotEmpty()
            if (!hasDefault && !hasMapping) {
                errors[FEAST_PUSH_SOURCE_NAME] =
                    "Provide '$FEAST_PUSH_SOURCE_NAME' or a non-empty '$TOPIC_PUSH_SOURCE_MAPPING'"
            }
            return errors
        }

        private fun buildConfigDef(): ConfigDef = ConfigDef().apply {
            define(
                FEAST_URL, ConfigDef.Type.STRING, ConfigDef.NO_DEFAULT_VALUE, UriValidator,
                ConfigDef.Importance.HIGH,
                "Base URL of the Feast Feature Server. The connector POSTs to {feast.url}/push.",
                GROUP_FEAST, 1, ConfigDef.Width.LONG, "Feast URL",
            )
            define(
                FEAST_PUSH_SOURCE_NAME, ConfigDef.Type.STRING, "", ConfigDef.Importance.HIGH,
                "Default Feast push source name. Required unless every assigned topic is covered " +
                        "by '$TOPIC_PUSH_SOURCE_MAPPING'.",
                GROUP_FEAST, 2, ConfigDef.Width.MEDIUM, "Default push source",
            )
            define(
                FEAST_PUSH_MODE, ConfigDef.Type.STRING, PushMode.ONLINE.apiValue,
                ConfigDef.ValidString.`in`(*PushMode.ALL_VALUES.toTypedArray()),
                ConfigDef.Importance.MEDIUM,
                "Where Feast should write: online, offline, or online_and_offline.",
                GROUP_FEAST, 3, ConfigDef.Width.MEDIUM, "Push mode",
            )
            define(
                TOPIC_PUSH_SOURCE_MAPPING, ConfigDef.Type.STRING, "", MappingValidator,
                ConfigDef.Importance.MEDIUM,
                "Per-topic push source overrides as 'topic1:source1,topic2:source2'.",
                GROUP_MAPPING, 1, ConfigDef.Width.LONG, "Topic to push source mapping",
            )
            define(
                AUTH_TYPE, ConfigDef.Type.STRING, AuthType.NONE.configValue,
                ConfigDef.ValidString.`in`(*AuthType.ALL_VALUES.toTypedArray()),
                ConfigDef.Importance.MEDIUM,
                "Authentication scheme for Feast requests: none or bearer.",
                GROUP_AUTH, 1, ConfigDef.Width.SHORT, "Auth type",
            )
            define(
                AUTH_BEARER_TOKEN, ConfigDef.Type.PASSWORD, null, ConfigDef.Importance.MEDIUM,
                "Bearer token sent as 'Authorization: Bearer <token>'. Required when auth.type=bearer.",
                GROUP_AUTH, 2, ConfigDef.Width.LONG, "Bearer token",
            )
            define(
                REQUEST_TIMEOUT_MS, ConfigDef.Type.INT, 30000, ConfigDef.Range.atLeast(1),
                ConfigDef.Importance.LOW, "Per-request HTTP timeout in milliseconds.",
                GROUP_BATCH, 1, ConfigDef.Width.SHORT, "Request timeout (ms)",
            )
            define(
                BATCH_SIZE, ConfigDef.Type.INT, 500, ConfigDef.Range.atLeast(1),
                ConfigDef.Importance.MEDIUM, "Maximum rows per push request, per push source.",
                GROUP_BATCH, 2, ConfigDef.Width.SHORT, "Batch size",
            )
            define(
                LINGER_MS, ConfigDef.Type.LONG, 1000L, ConfigDef.Range.atLeast(0),
                ConfigDef.Importance.MEDIUM,
                "Maximum time a partial batch waits before being flushed, in milliseconds.",
                GROUP_BATCH, 3, ConfigDef.Width.SHORT, "Linger (ms)",
            )
            define(
                MAX_RETRIES, ConfigDef.Type.INT, 5, ConfigDef.Range.atLeast(0),
                ConfigDef.Importance.MEDIUM, "Maximum retries for a transient Feast push failure.",
                GROUP_BATCH, 4, ConfigDef.Width.SHORT, "Max retries",
            )
            define(
                RETRY_BACKOFF_MS, ConfigDef.Type.LONG, 1000L, ConfigDef.Range.atLeast(0),
                ConfigDef.Importance.LOW,
                "Base backoff between retries in milliseconds; grows exponentially with jitter.",
                GROUP_BATCH, 5, ConfigDef.Width.SHORT, "Retry backoff (ms)",
            )
            define(
                EVENT_TIMESTAMP_FIELD, ConfigDef.Type.STRING, "event_timestamp", NonEmptyString,
                ConfigDef.Importance.MEDIUM,
                "Event field holding the ISO-8601 event timestamp; preserved into the Feast payload.",
                GROUP_FEAST, 4, ConfigDef.Width.MEDIUM, "Event timestamp field",
            )
            define(
                ENTITY_KEY_FIELDS, ConfigDef.Type.LIST, emptyList<String>(),
                ConfigDef.Importance.MEDIUM,
                "Entity/join-key columns that must be present and non-null in every event.",
                GROUP_FEAST, 5, ConfigDef.Width.MEDIUM, "Entity key fields",
            )
            define(
                SCHEMA_REGISTRY_URL, ConfigDef.Type.STRING, "", OptionalUriValidator,
                ConfigDef.Importance.MEDIUM,
                "Optional Confluent-compatible Schema Registry base URL. When set, ByteArray " +
                        "record values are decoded as Avro using the Confluent wire format.",
                GROUP_SCHEMA_REGISTRY, 1, ConfigDef.Width.LONG, "Schema Registry URL",
            )
            define(
                SCHEMA_REGISTRY_REQUEST_TIMEOUT_MS, ConfigDef.Type.INT, 10000, ConfigDef.Range.atLeast(1),
                ConfigDef.Importance.LOW, "Per-request Schema Registry timeout in milliseconds.",
                GROUP_SCHEMA_REGISTRY, 2, ConfigDef.Width.SHORT, "Schema Registry request timeout (ms)",
            )
            define(
                SCHEMA_REGISTRY_CACHE_SIZE, ConfigDef.Type.INT, 1000, ConfigDef.Range.atLeast(1),
                ConfigDef.Importance.LOW, "Maximum number of Avro schemas cached by schema id.",
                GROUP_SCHEMA_REGISTRY, 3, ConfigDef.Width.SHORT, "Schema cache size",
            )
            define(
                DLQ_CONTEXT_HEADERS_ENABLE, ConfigDef.Type.BOOLEAN, true, ConfigDef.Importance.LOW,
                "Attach connector context headers (__feast_error_*) to records reported to the DLQ.",
                GROUP_ERRORS, 1, ConfigDef.Width.SHORT, "DLQ context headers",
            )
        }
    }

    private object OptionalUriValidator : ConfigDef.Validator {
        override fun ensureValid(name: String, value: Any?) {
            val s = value as? String ?: return
            if (s.isBlank()) return
            UriValidator.ensureValid(name, value)
        }

        override fun toString(): String = "blank or http(s) URL"
    }

    private object UriValidator : ConfigDef.Validator {
        override fun ensureValid(name: String, value: Any?) {
            val s = value as? String
            if (s.isNullOrBlank()) throw ConfigException(name, value, "must be a non-empty URL")
            val uri = try {
                URI(s)
            } catch (e: Exception) {
                throw ConfigException(name, value, "is not a valid URI: ${e.message}")
            }
            if (uri.scheme != "http" && uri.scheme != "https") {
                throw ConfigException(name, value, "must be an http(s) URL")
            }
        }

        override fun toString(): String = "http(s) URL"
    }

    private object MappingValidator : ConfigDef.Validator {
        override fun ensureValid(name: String, value: Any?) {
            val s = value as? String ?: return
            try {
                TopicPushSourceMapping.parse(s)
            } catch (e: IllegalArgumentException) {
                throw ConfigException(name, value, e.message)
            }
        }

        override fun toString(): String = "comma-separated topic:source pairs"
    }

    private object NonEmptyString : ConfigDef.Validator {
        override fun ensureValid(name: String, value: Any?) {
            if ((value as? String).isNullOrBlank()) {
                throw ConfigException(name, value, "must not be blank")
            }
        }

        override fun toString(): String = "non-empty string"
    }
}
