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

/**
 * Pushes feature batches to Feast. The only abstraction over the network, so it can be faked in
 * unit tests and mocked (WireMock) in integration tests.
 */
interface FeastClient : AutoCloseable {
    /**
     * Pushes a single batch.
     *
     * @throws RetriableFeastException on a transient failure worth retrying.
     * @throws NonRetriableFeastException on a permanent failure.
     */
    fun push(request: PushRequest)

    override fun close() {}
}
