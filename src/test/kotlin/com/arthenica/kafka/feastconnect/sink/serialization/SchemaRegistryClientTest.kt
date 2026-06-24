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

package com.arthenica.kafka.feastconnect.sink.serialization

import com.fasterxml.jackson.databind.ObjectMapper
import com.github.tomakehurst.wiremock.WireMockServer
import com.github.tomakehurst.wiremock.client.WireMock.aResponse
import com.github.tomakehurst.wiremock.client.WireMock.get
import com.github.tomakehurst.wiremock.client.WireMock.getRequestedFor
import com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo
import com.github.tomakehurst.wiremock.core.WireMockConfiguration.options
import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.time.Duration

class SchemaRegistryClientTest {

    private lateinit var server: WireMockServer
    private val mapper = ObjectMapper()

    @BeforeEach
    fun setUp() {
        server = WireMockServer(options().dynamicPort())
        server.start()
    }

    @AfterEach
    fun tearDown() {
        if (server.isRunning) server.stop()
    }

    private fun client() =
        SchemaRegistryClient(
            schemaRegistryUrl = "http://localhost:${server.port()}",
            requestTimeout = Duration.ofSeconds(5),
            maxCacheSize = 10,
            mapper = mapper,
        )

    private fun registryResponse(
        schema: String,
        schemaType: String? = null,
        references: List<Map<String, Any>> = emptyList(),
    ): String {
        val body = linkedMapOf<String, Any>("schema" to schema)
        if (schemaType != null) body["schemaType"] = schemaType
        if (references.isNotEmpty()) body["references"] = references
        return mapper.writeValueAsString(body)
    }

    @Test
    fun `loads avro schema by id and defaults missing schema type to avro`() {
        server.stubFor(
            get(urlEqualTo("/schemas/ids/17"))
                .willReturn(aResponse().withStatus(200).withBody(registryResponse("""{"type":"record"}"""))),
        )

        val schema = client().registeredSchemaForId(17)

        assertThat(schema.schemaType).isEqualTo("AVRO")
        assertThat(schema.schema).isEqualTo("""{"type":"record"}""")
        assertThat(schema.references).isEmpty()
    }

    @Test
    fun `loads json schema by id`() {
        server.stubFor(
            get(urlEqualTo("/schemas/ids/31"))
                .willReturn(aResponse().withStatus(200).withBody(registryResponse("""{"type":"object"}""", "JSON"))),
        )

        val schema = client().registeredSchemaForId(31)

        assertThat(schema.schemaType).isEqualTo("JSON")
        assertThat(schema.schema).isEqualTo("""{"type":"object"}""")
    }

    @Test
    fun `loads protobuf schema references by id`() {
        server.stubFor(
            get(urlEqualTo("/schemas/ids/41"))
                .willReturn(
                    aResponse().withStatus(200).withBody(
                        registryResponse(
                            schema = """syntax = "proto3"; import "common.proto"; message Trip {}""",
                            schemaType = "PROTOBUF",
                            references = listOf(
                                mapOf("name" to "common.proto", "subject" to "common value", "version" to 1),
                            ),
                        ),
                    ),
                ),
        )

        val schema = client().registeredSchemaForId(41)

        assertThat(schema.schemaType).isEqualTo("PROTOBUF")
        assertThat(schema.references)
            .containsExactly(SchemaReference("common.proto", "common value", 1))
    }

    @Test
    fun `loads referenced schema by subject and version`() {
        server.stubFor(
            get(urlEqualTo("/subjects/common%20value/versions/1"))
                .willReturn(
                    aResponse().withStatus(200)
                        .withBody(registryResponse("""syntax = "proto3"; message Entity {}""", "PROTOBUF")),
                ),
        )

        val schema = client().registeredSchemaForReference("common value", 1)

        assertThat(schema.schemaType).isEqualTo("PROTOBUF")
        assertThat(schema.schema).contains("message Entity")
        server.verify(getRequestedFor(urlEqualTo("/subjects/common%20value/versions/1")))
    }

    @Test
    fun `404 schema registry responses are non retriable`() {
        server.stubFor(get(urlEqualTo("/schemas/ids/404")).willReturn(aResponse().withStatus(404)))

        assertThatThrownBy { client().registeredSchemaForId(404) }
            .isInstanceOf(SchemaRegistryException::class.java)
            .extracting("retriable")
            .isEqualTo(false)
    }

    @Test
    fun `5xx schema registry responses are retriable`() {
        server.stubFor(get(urlEqualTo("/schemas/ids/500")).willReturn(aResponse().withStatus(503)))

        assertThatThrownBy { client().registeredSchemaForId(500) }
            .isInstanceOf(SchemaRegistryException::class.java)
            .extracting("retriable")
            .isEqualTo(true)
    }
}
