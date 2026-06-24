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

import com.arthenica.kafka.feastconnect.sink.config.PushMode
import com.arthenica.kafka.feastconnect.sink.serialization.FeatureRow
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

class FeastPushPayloadBuilderTest {

    private val builder = FeastPushPayloadBuilder()

    private fun row(vararg pairs: Pair<String, Any?>) = FeatureRow(linkedMapOf(*pairs))

    @Test
    fun `columnarises rows that share keys`() {
        val request = builder.build(
            "taxi_src",
            listOf(row("trip_id" to "a", "fare" to 1.0), row("trip_id" to "b", "fare" to 2.0)),
            PushMode.ONLINE_AND_OFFLINE,
        )
        assertThat(request.pushSourceName).isEqualTo("taxi_src")
        assertThat(request.to).isEqualTo("online_and_offline")
        assertThat(request.df["trip_id"]).containsExactly("a", "b")
        assertThat(request.df["fare"]).containsExactly(1.0, 2.0)
    }

    @Test
    fun `unions columns and fills missing cells with null`() {
        val request = builder.build(
            "taxi_src",
            listOf(row("trip_id" to "a", "tip" to 3.0), row("trip_id" to "b")),
            PushMode.ONLINE,
        )
        assertThat(request.df.keys).containsExactly("trip_id", "tip")
        assertThat(request.df["trip_id"]).containsExactly("a", "b")
        assertThat(request.df["tip"]).containsExactly(3.0, null)
    }

    @Test
    fun `rejects an empty batch`() {
        assertThatThrownBy { builder.build("taxi_src", emptyList(), PushMode.ONLINE) }
            .isInstanceOf(IllegalArgumentException::class.java)
    }
}
