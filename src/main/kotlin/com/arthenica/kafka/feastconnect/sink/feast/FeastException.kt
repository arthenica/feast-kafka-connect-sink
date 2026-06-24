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

package com.arthenica.kafka.feastconnect.sink.feast

/** Base type for failures raised while pushing to the Feast Feature Server. */
sealed class FeastException(message: String, cause: Throwable? = null) : RuntimeException(message, cause)

/**
 * A transient failure (I/O error, timeout, HTTP 429, or HTTP 5xx) that is worth retrying.
 */
class RetriableFeastException(message: String, cause: Throwable? = null) : FeastException(message, cause)

/**
 * A permanent failure (HTTP 4xx other than 429, or a serialization error). Retrying will not help;
 * the offending batch is routed to the dead-letter queue.
 */
class NonRetriableFeastException(
    val statusCode: Int,
    val body: String,
    message: String,
) : FeastException(message)
