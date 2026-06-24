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

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test

class TopicPushSourceMappingTest {

    @Test
    fun `parses comma separated pairs`() {
        assertThat(TopicPushSourceMapping.parse("a:x,b:y"))
            .containsExactlyEntriesOf(linkedMapOf("a" to "x", "b" to "y"))
    }

    @Test
    fun `tolerates surrounding whitespace`() {
        assertThat(TopicPushSourceMapping.parse(" a : x , b : y "))
            .containsExactlyEntriesOf(linkedMapOf("a" to "x", "b" to "y"))
    }

    @Test
    fun `blank string yields empty map`() {
        assertThat(TopicPushSourceMapping.parse("   ")).isEmpty()
    }

    @Test
    fun `resolve prefers mapping then default`() {
        val mapping = TopicPushSourceMapping(mapOf("a" to "x"), "fallback")
        assertThat(mapping.resolve("a")).isEqualTo("x")
        assertThat(mapping.resolve("missing")).isEqualTo("fallback")
    }

    @Test
    fun `resolve returns null when unmapped and no default`() {
        val mapping = TopicPushSourceMapping(mapOf("a" to "x"), null)
        assertThat(mapping.resolve("missing")).isNull()
    }

    @Test
    fun `rejects malformed entries`() {
        assertThatThrownBy { TopicPushSourceMapping.parse("a") }
            .isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy { TopicPushSourceMapping.parse(":y") }
            .isInstanceOf(IllegalArgumentException::class.java)
        assertThatThrownBy { TopicPushSourceMapping.parse("a:") }
            .isInstanceOf(IllegalArgumentException::class.java)
    }
}
