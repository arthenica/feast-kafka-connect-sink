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

import com.fasterxml.jackson.annotation.JsonProperty

/**
 * Body of a Feast Feature Server `POST /push` request.
 *
 * [df] is column-oriented (column name -> values aligned across rows), matching the server's
 * `pandas.DataFrame(df)` parsing. Annotations are placed on the getters so serialization is
 * correct regardless of whether the Jackson Kotlin module is registered.
 */
data class PushRequest(
    @get:JsonProperty("push_source_name") val pushSourceName: String,
    @get:JsonProperty("df") val df: Map<String, List<Any?>>,
    @get:JsonProperty("to") val to: String,
)
