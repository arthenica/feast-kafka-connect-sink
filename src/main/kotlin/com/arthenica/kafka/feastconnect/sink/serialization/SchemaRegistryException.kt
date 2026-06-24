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

package com.arthenica.kafka.feastconnect.sink.serialization

/**
 * Raised when an Avro schema cannot be obtained from Schema Registry.
 *
 * Retriable failures are operational issues (timeouts, I/O, 5xx) and should pause the task.
 * Non-retriable failures are record-level issues, such as an unknown schema id.
 */
class SchemaRegistryException(
    message: String,
    val retriable: Boolean,
    cause: Throwable? = null,
) : Exception(message, cause)
