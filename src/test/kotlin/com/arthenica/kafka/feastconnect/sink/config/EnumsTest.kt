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

class EnumsTest {

    @Test
    fun `push mode maps config strings to api values`() {
        assertThat(PushMode.fromConfig("online_and_offline")).isEqualTo(PushMode.ONLINE_AND_OFFLINE)
        assertThat(PushMode.ONLINE_AND_OFFLINE.apiValue).isEqualTo("online_and_offline")
        assertThat(PushMode.ALL_VALUES).containsExactly("online", "offline", "online_and_offline")
    }

    @Test
    fun `push mode rejects unknown value`() {
        assertThatThrownBy { PushMode.fromConfig("bogus") }
            .isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("feast.push.mode")
    }

    @Test
    fun `auth type maps config strings`() {
        assertThat(AuthType.fromConfig("bearer")).isEqualTo(AuthType.BEARER)
        assertThat(AuthType.fromConfig("none")).isEqualTo(AuthType.NONE)
        assertThat(AuthType.ALL_VALUES).containsExactly("none", "bearer")
    }

    @Test
    fun `auth type rejects unknown value`() {
        assertThatThrownBy { AuthType.fromConfig("oauth") }
            .isInstanceOf(IllegalArgumentException::class.java)
            .hasMessageContaining("auth.type")
    }
}
