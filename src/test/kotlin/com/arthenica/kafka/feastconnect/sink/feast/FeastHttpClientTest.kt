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
import com.github.tomakehurst.wiremock.WireMockServer
import com.github.tomakehurst.wiremock.client.WireMock.*
import com.github.tomakehurst.wiremock.core.WireMockConfiguration.options
import io.mockk.every
import io.mockk.mockk
import io.mockk.slot
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.catchThrowable
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration

class FeastHttpClientTest {

    private lateinit var server: WireMockServer
    private val mapper = ObjectMapper()
    private val request = PushRequest("taxi_src", mapOf("trip_id" to listOf("a", "b")), "online")

    @BeforeEach
    fun setUp() {
        server = WireMockServer(options().dynamicPort())
        server.start()
    }

    @AfterEach
    fun tearDown() {
        if (server.isRunning) server.stop()
    }

    private fun client(auth: AuthType = AuthType.NONE, token: String? = null) =
        FeastHttpClient(
            baseUrl = "http://localhost:${server.port()}",
            authType = auth,
            bearerToken = token,
            requestTimeout = Duration.ofSeconds(5),
            mapper = mapper,
        )

    @Test
    fun `posts column-oriented payload to push endpoint`() {
        server.stubFor(post(urlEqualTo("/push")).willReturn(aResponse().withStatus(200)))

        client().push(request)

        server.verify(
            postRequestedFor(urlEqualTo("/push"))
                .withHeader("Content-Type", equalTo("application/json"))
                .withRequestBody(matchingJsonPath("$.push_source_name", equalTo("taxi_src")))
                .withRequestBody(matchingJsonPath("$.to", equalTo("online")))
                .withRequestBody(matchingJsonPath("$.df.trip_id[0]", equalTo("a"))),
        )
    }

    @Test
    fun `adds bearer header when configured`() {
        server.stubFor(post(urlEqualTo("/push")).willReturn(aResponse().withStatus(200)))

        client(AuthType.BEARER, "tkn").push(request)

        server.verify(
            postRequestedFor(urlEqualTo("/push"))
                .withHeader("Authorization", equalTo("Bearer tkn")),
        )
    }

    @Test
    fun `omits auth header when auth type is none`() {
        server.stubFor(post(urlEqualTo("/push")).willReturn(aResponse().withStatus(200)))

        client().push(request)

        server.verify(postRequestedFor(urlEqualTo("/push")).withoutHeader("Authorization"))
    }

    @Test
    fun `uses http 1_1 for feast requests`() {
        val requestSlot = slot<HttpRequest>()
        val httpClient = mockk<HttpClient>()
        val response = mockk<HttpResponse<String>>()
        every { response.statusCode() } returns 200
        every { response.body() } returns ""
        every { httpClient.send(capture(requestSlot), any<HttpResponse.BodyHandler<String>>()) } returns response

        FeastHttpClient(
            baseUrl = "http://localhost:${server.port()}",
            authType = AuthType.NONE,
            bearerToken = null,
            requestTimeout = Duration.ofSeconds(5),
            mapper = mapper,
            httpClient = httpClient,
        ).push(request)

        assertThat(requestSlot.captured.version()).hasValue(HttpClient.Version.HTTP_1_1)
    }

    @Test
    fun `server and throttling errors are retriable`() {
        for (code in intArrayOf(500, 503, 429)) {
            server.resetAll()
            server.stubFor(post(urlEqualTo("/push")).willReturn(aResponse().withStatus(code)))
            assertThat(catchThrowable { client().push(request) })
                .describedAs("status %d", code)
                .isInstanceOf(RetriableFeastException::class.java)
        }
    }

    @Test
    fun `client errors are non retriable and carry status and body`() {
        server.stubFor(
            post(urlEqualTo("/push")).willReturn(aResponse().withStatus(400).withBody("bad schema")),
        )

        val thrown = catchThrowable { client().push(request) }

        assertThat(thrown).isInstanceOf(NonRetriableFeastException::class.java)
        val ex = thrown as NonRetriableFeastException
        assertThat(ex.statusCode).isEqualTo(400)
        assertThat(ex.body).contains("bad schema")
    }

    @Test
    fun `connection failure is retriable`() {
        val port = server.port()
        server.stop()
        val offlineClient = FeastHttpClient(
            baseUrl = "http://localhost:$port",
            authType = AuthType.NONE,
            bearerToken = null,
            requestTimeout = Duration.ofSeconds(2),
            mapper = mapper,
        )
        assertThat(catchThrowable { offlineClient.push(request) })
            .isInstanceOf(RetriableFeastException::class.java)
    }
}
