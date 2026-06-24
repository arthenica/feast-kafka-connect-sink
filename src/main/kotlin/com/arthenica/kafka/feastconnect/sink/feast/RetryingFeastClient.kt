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

import com.arthenica.kafka.feastconnect.sink.metrics.FeastSinkMetrics
import org.slf4j.LoggerFactory
import java.util.*

/**
 * Decorates a [FeastClient] with bounded retries on [RetriableFeastException], using exponential
 * backoff with full jitter. [NonRetriableFeastException] propagates immediately. After exhausting
 * [maxRetries] the last [RetriableFeastException] is rethrown for the caller to handle.
 *
 * [sleeper] and [random] are injectable for deterministic tests.
 */
class RetryingFeastClient(
    private val delegate: FeastClient,
    private val maxRetries: Int,
    private val backoffMs: Long,
    private val metrics: FeastSinkMetrics,
    private val sleeper: (Long) -> Unit = { Thread.sleep(it) },
    private val random: Random = Random(),
) : FeastClient {

    override fun push(request: PushRequest) {
        var attempt = 0
        while (true) {
            try {
                delegate.push(request)
                return
            } catch (e: RetriableFeastException) {
                if (attempt >= maxRetries) {
                    log.error("Feast push failed after {} retries: {}", maxRetries, e.message)
                    throw e
                }
                val base = if (backoffMs > 0) backoffMs shl attempt else 0L
                val jitter = if (base > 0) (random.nextDouble() * base).toLong() else 0L
                val delay = base + jitter
                metrics.pushRetry()
                log.warn(
                    "Feast push attempt {} failed ({}); retrying in {} ms",
                    attempt + 1, e.message, delay,
                )
                sleeper(delay)
                attempt++
            }
        }
    }

    override fun close() = delegate.close()

    companion object {
        private val log = LoggerFactory.getLogger(RetryingFeastClient::class.java)
    }
}
