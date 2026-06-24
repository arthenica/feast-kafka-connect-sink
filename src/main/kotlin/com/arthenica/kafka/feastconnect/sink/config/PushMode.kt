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
 * Target store for a Feast push, mapped to the Feast Feature Server `to` field.
 */
enum class PushMode(val apiValue: String) {
    ONLINE("online"),
    OFFLINE("offline"),
    ONLINE_AND_OFFLINE("online_and_offline");

    companion object {
        val ALL_VALUES: List<String> = entries.map { it.apiValue }

        fun fromConfig(value: String): PushMode =
            entries.firstOrNull { it.apiValue == value }
                ?: throw IllegalArgumentException(
                    "Invalid feast.push.mode '$value'; valid values: $ALL_VALUES",
                )
    }
}
