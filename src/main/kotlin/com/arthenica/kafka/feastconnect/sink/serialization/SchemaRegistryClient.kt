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
import java.net.URI
import java.net.URLEncoder
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.charset.StandardCharsets
import java.time.Duration

/**
 * Minimal Schema Registry client for the Confluent wire format.
 *
 * The connector only needs id-based writer schema lookup (`GET /schemas/ids/{id}`), so this keeps
 * registry behavior local and avoids bringing in a full serializer stack.
 */
class SchemaRegistryClient(
    schemaRegistryUrl: String,
    private val requestTimeout: Duration,
    private val maxCacheSize: Int,
    private val mapper: ObjectMapper,
    private val httpClient: HttpClient = HttpClient.newHttpClient(),
) : RegisteredSchemaProvider {

    private val baseUrl = schemaRegistryUrl.trimEnd('/')
    private val cache = object : LinkedHashMap<Int, RegisteredSchema>(maxCacheSize, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<Int, RegisteredSchema>?): Boolean =
            size > maxCacheSize
    }
    private val referenceCache = object : LinkedHashMap<String, RegisteredSchema>(maxCacheSize, 0.75f, true) {
        override fun removeEldestEntry(eldest: MutableMap.MutableEntry<String, RegisteredSchema>?): Boolean =
            size > maxCacheSize
    }

    override fun registeredSchemaForId(id: Int): RegisteredSchema {
        synchronized(cache) {
            cache[id]?.let { return it }
        }

        val registeredSchema = fetch("/schemas/ids/$id", "schema id $id")

        synchronized(cache) {
            cache[id] = registeredSchema
        }
        return registeredSchema
    }

    override fun registeredSchemaForReference(subject: String, version: Int): RegisteredSchema {
        val key = "$subject@$version"
        synchronized(referenceCache) {
            referenceCache[key]?.let { return it }
        }

        val encodedSubject = URLEncoder.encode(subject, StandardCharsets.UTF_8).replace("+", "%20")
        val registeredSchema =
            fetch("/subjects/$encodedSubject/versions/$version", "schema reference $subject version $version")

        synchronized(referenceCache) {
            referenceCache[key] = registeredSchema
        }
        return registeredSchema
    }

    private fun fetch(path: String, description: String): RegisteredSchema {
        val request = HttpRequest.newBuilder()
            .uri(URI.create("$baseUrl$path"))
            .timeout(requestTimeout)
            .GET()
            .header("Accept", "application/vnd.schemaregistry.v1+json, application/json")
            .build()

        val response = try {
            httpClient.send(request, HttpResponse.BodyHandlers.ofString())
        } catch (e: Exception) {
            throw SchemaRegistryException("Schema Registry lookup failed for $description: ${e.message}", true, e)
        }

        return when (response.statusCode()) {
            200 -> parseRegisteredSchema(description, response.body())
            404 -> throw SchemaRegistryException("Schema Registry does not contain $description", false)
            in 500..599 -> throw SchemaRegistryException(
                "Schema Registry returned HTTP ${response.statusCode()} for $description",
                true,
            )

            else -> throw SchemaRegistryException(
                "Schema Registry returned HTTP ${response.statusCode()} for $description",
                false,
            )
        }
    }

    private fun parseRegisteredSchema(description: String, body: String): RegisteredSchema {
        val node = try {
            mapper.readTree(body)
        } catch (e: Exception) {
            throw SchemaRegistryException("Schema Registry returned invalid JSON for $description", true, e)
        }

        val schemaType = node.path("schemaType").asText("AVRO")
        val schemaText = node.path("schema").asText(null)
            ?: throw SchemaRegistryException("Schema Registry response for $description has no schema", true)
        val references = node.path("references")
            .takeIf { it.isArray }
            ?.map { ref ->
                SchemaReference(
                    name = ref.path("name").asText(),
                    subject = ref.path("subject").asText(),
                    version = ref.path("version").asInt(),
                )
            }
            .orEmpty()

        return RegisteredSchema(schemaType, schemaText, references)
    }
}
