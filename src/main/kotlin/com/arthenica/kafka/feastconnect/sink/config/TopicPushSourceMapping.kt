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

/**
 * Resolves a Kafka topic to its target Feast push source.
 *
 * A per-topic mapping (parsed from `topic.to.push.source.mapping`) takes precedence;
 * unmapped topics fall back to the optional default (`feast.push.source.name`).
 */
class TopicPushSourceMapping(
    private val mapping: Map<String, String>,
    private val defaultPushSource: String?,
) {
    fun resolve(topic: String): String? = mapping[topic] ?: defaultPushSource

    companion object {
        /**
         * Parses `"topic1:source1,topic2:source2"` into a map.
         *
         * @throws IllegalArgumentException if any entry is not a non-empty `topic:source` pair.
         */
        fun parse(raw: String): Map<String, String> {
            if (raw.isBlank()) return emptyMap()
            return raw.split(",")
                .map { it.trim() }
                .filter { it.isNotEmpty() }
                .associate { pair ->
                    val idx = pair.indexOf(':')
                    require(idx > 0 && idx < pair.length - 1) {
                        "Invalid topic.to.push.source.mapping entry '$pair'; expected 'topic:source'"
                    }
                    pair.substring(0, idx).trim() to pair.substring(idx + 1).trim()
                }
        }
    }
}
