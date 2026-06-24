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

package com.arthenica.kafka.feastconnect.sink.batching

import com.arthenica.kafka.feastconnect.sink.serialization.FeatureRow
import org.apache.kafka.connect.sink.SinkRecord

/**
 * A converted record awaiting a push, paired with its originating [SinkRecord] so it can be
 * routed to the dead-letter queue if the push permanently fails.
 */
data class BufferedRecord(val record: SinkRecord, val row: FeatureRow)
