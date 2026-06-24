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
import io.mockk.*
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import java.util.*

class RetryingFeastClientTest {

    private val request = PushRequest("taxi_src", mapOf("a" to listOf(1)), "online")
    private val metrics = mockk<FeastSinkMetrics>(relaxed = true)
    private val sleeps = mutableListOf<Long>()
    private val sleeper: (Long) -> Unit = { sleeps.add(it) }

    @Test
    fun `succeeds on first attempt without retry or sleep`() {
        val delegate = mockk<FeastClient>()
        every { delegate.push(any()) } just Runs

        RetryingFeastClient(delegate, maxRetries = 5, backoffMs = 100, metrics = metrics, sleeper = sleeper)
            .push(request)

        verify(exactly = 1) { delegate.push(request) }
        verify(exactly = 0) { metrics.pushRetry() }
        assertThat(sleeps).isEmpty()
    }

    @Test
    fun `retries on transient failures then succeeds with growing backoff`() {
        val delegate = mockk<FeastClient>()
        var calls = 0
        every { delegate.push(any()) } answers {
            calls++
            if (calls <= 2) throw RetriableFeastException("transient $calls")
        }

        RetryingFeastClient(delegate, 5, 100, metrics, sleeper, Random(1)).push(request)

        verify(exactly = 3) { delegate.push(request) }
        verify(exactly = 2) { metrics.pushRetry() }
        assertThat(sleeps).hasSize(2)
        assertThat(sleeps[0]).isBetween(100L, 200L)
        assertThat(sleeps[1]).isBetween(200L, 400L)
    }

    @Test
    fun `exhausts retries and rethrows the retriable failure`() {
        val delegate = mockk<FeastClient>()
        every { delegate.push(any()) } throws RetriableFeastException("always")

        assertThatThrownBy {
            RetryingFeastClient(delegate, maxRetries = 2, backoffMs = 10, metrics = metrics, sleeper = sleeper)
                .push(request)
        }.isInstanceOf(RetriableFeastException::class.java)

        verify(exactly = 3) { delegate.push(request) } // initial + 2 retries
        verify(exactly = 2) { metrics.pushRetry() }
    }

    @Test
    fun `non retriable failure propagates immediately`() {
        val delegate = mockk<FeastClient>()
        every { delegate.push(any()) } throws NonRetriableFeastException(400, "bad", "bad request")

        assertThatThrownBy {
            RetryingFeastClient(delegate, maxRetries = 5, backoffMs = 10, metrics = metrics, sleeper = sleeper)
                .push(request)
        }.isInstanceOf(NonRetriableFeastException::class.java)

        verify(exactly = 1) { delegate.push(request) }
        verify(exactly = 0) { metrics.pushRetry() }
        assertThat(sleeps).isEmpty()
    }
}
