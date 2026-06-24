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

import com.arthenica.kafka.feastconnect.sink.config.AuthType
import com.fasterxml.jackson.databind.ObjectMapper
import org.slf4j.LoggerFactory
import java.io.IOException
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration

/**
 * [FeastClient] backed by the JDK [HttpClient]. Maps HTTP/transport outcomes to
 * [RetriableFeastException] (I/O, timeout, 429, 5xx) or [NonRetriableFeastException] (other 4xx).
 */
class FeastHttpClient(
    baseUrl: String,
    private val authType: AuthType,
    private val bearerToken: String?,
    private val requestTimeout: Duration,
    private val mapper: ObjectMapper,
    private val httpClient: HttpClient = HttpClient.newBuilder()
        .connectTimeout(requestTimeout)
        .version(HttpClient.Version.HTTP_1_1)
        .build(),
) : FeastClient {

    private val pushUri: URI = URI.create(baseUrl.trimEnd('/') + "/push")

    override fun push(request: PushRequest) {
        val body = try {
            mapper.writeValueAsBytes(request)
        } catch (e: Exception) {
            throw NonRetriableFeastException(-1, "", "failed to serialize push request: ${e.message}")
        }

        val httpRequest = HttpRequest.newBuilder(pushUri)
            .timeout(requestTimeout)
            .version(HttpClient.Version.HTTP_1_1)
            .header("Content-Type", "application/json")
            .apply {
                if (authType == AuthType.BEARER && !bearerToken.isNullOrBlank()) {
                    header("Authorization", "Bearer $bearerToken")
                }
            }
            .POST(HttpRequest.BodyPublishers.ofByteArray(body))
            .build()

        val response = try {
            httpClient.send(httpRequest, HttpResponse.BodyHandlers.ofString())
        } catch (e: IOException) {
            throw RetriableFeastException("I/O error calling Feast at $pushUri: ${e.message}", e)
        } catch (e: InterruptedException) {
            Thread.currentThread().interrupt()
            throw RetriableFeastException("interrupted calling Feast at $pushUri", e)
        }

        val status = response.statusCode()
        when {
            status in 200..299 ->
                log.debug(
                    "Feast push ok status={} pushSource={} rows={}",
                    status, request.pushSourceName, request.df.values.firstOrNull()?.size ?: 0,
                )

            status == 429 || status in 500..599 ->
                throw RetriableFeastException(
                    "Feast push transient failure status=$status body=${response.body().take(500)}",
                )

            else ->
                throw NonRetriableFeastException(
                    status,
                    response.body(),
                    "Feast push rejected status=$status body=${response.body().take(500)}",
                )
        }
    }

    companion object {
        private val log = LoggerFactory.getLogger(FeastHttpClient::class.java)
    }
}
