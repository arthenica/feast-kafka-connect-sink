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

/**
 * Assembles a batch of [FeatureRow]s into a column-oriented [PushRequest].
 *
 * Columns are the union of all row keys in first-seen order; a row missing a column contributes
 * `null` for that column, keeping every column list the same length and row-aligned.
 */
class FeastPushPayloadBuilder {
    fun build(pushSource: String, rows: List<FeatureRow>, mode: PushMode): PushRequest {
        require(rows.isNotEmpty()) { "Cannot build a push payload from zero rows" }
        val columns = LinkedHashSet<String>()
        rows.forEach { columns.addAll(it.values.keys) }
        val df = LinkedHashMap<String, List<Any?>>(columns.size)
        for (column in columns) {
            df[column] = rows.map { it.values[column] }
        }
        return PushRequest(pushSource, df, mode.apiValue)
    }
}
