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

import org.slf4j.LoggerFactory
import java.util.*

/** Reads the build version filtered into `version.properties` at build time. */
object Version {
    val value: String = load()

    private fun load(): String =
        try {
            Version::class.java
                .getResourceAsStream("/com/arthenica/kafka/feastconnect/sink/version.properties")
                ?.use { stream ->
                    val properties = Properties()
                    properties.load(stream)
                    properties.getProperty("version")?.takeIf { it.isNotBlank() }
                } ?: FALLBACK
        } catch (e: Exception) {
            LoggerFactory.getLogger(Version::class.java)
                .warn("Could not read version.properties, defaulting to {}: {}", FALLBACK, e.message)
            FALLBACK
        }

    private const val FALLBACK = "0.0.0"
}
