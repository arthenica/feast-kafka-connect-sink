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

/** Schema metadata returned by Schema Registry for an id-based lookup. */
data class RegisteredSchema(
    val schemaType: String,
    val schema: String,
    val references: List<SchemaReference> = emptyList(),
)

data class SchemaReference(
    val name: String,
    val subject: String,
    val version: Int,
)

/** Resolves raw Schema Registry schemas by id and, when available, by reference coordinates. */
fun interface RegisteredSchemaProvider {
    @Throws(SchemaRegistryException::class)
    fun registeredSchemaForId(id: Int): RegisteredSchema

    @Throws(SchemaRegistryException::class)
    fun registeredSchemaForReference(subject: String, version: Int): RegisteredSchema =
        throw SchemaRegistryException(
            "Schema Registry references are not supported by this schema provider: $subject version $version",
            false,
        )
}
