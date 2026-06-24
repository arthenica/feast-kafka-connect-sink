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
 * Authentication scheme used when calling the Feast Feature Server.
 */
enum class AuthType(val configValue: String) {
    NONE("none"),
    BEARER("bearer");

    companion object {
        val ALL_VALUES: List<String> = entries.map { it.configValue }

        fun fromConfig(value: String): AuthType =
            entries.firstOrNull { it.configValue == value }
                ?: throw IllegalArgumentException(
                    "Invalid auth.type '$value'; valid values: $ALL_VALUES",
                )
    }
}
