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

import com.google.protobuf.DescriptorProtos

/** Small proto3 parser that builds descriptors for dynamic Protobuf decoding. */
internal class ProtoSchemaParser {

    fun parse(schema: String, fileName: String): DescriptorProtos.FileDescriptorProto {
        val parser = Parser(Lexer(schema).tokens(), fileName)
        return parser.parseFile()
    }

    private data class Token(val text: String, val stringLiteral: Boolean = false)

    private class Lexer(private val input: String) {
        private var pos = 0

        fun tokens(): List<Token> {
            val tokens = mutableListOf<Token>()
            while (true) {
                skipWhitespaceAndComments()
                if (pos >= input.length) break
                val c = input[pos]
                when {
                    c == '"' || c == '\'' -> tokens.add(Token(readString(c), stringLiteral = true))
                    c.isLetter() || c == '_' || c == '.' -> tokens.add(Token(readIdentifier()))
                    c.isDigit() || c == '-' -> tokens.add(Token(readNumber()))
                    else -> {
                        tokens.add(Token(c.toString()))
                        pos++
                    }
                }
            }
            return tokens
        }

        private fun skipWhitespaceAndComments() {
            while (pos < input.length) {
                when {
                    input[pos].isWhitespace() -> pos++
                    input.startsWith("//", pos) -> {
                        pos += 2
                        while (pos < input.length && input[pos] != '\n') pos++
                    }

                    input.startsWith("/*", pos) -> {
                        pos += 2
                        while (pos + 1 < input.length && !input.startsWith("*/", pos)) pos++
                        if (pos + 1 < input.length) pos += 2
                    }

                    else -> return
                }
            }
        }

        private fun readIdentifier(): String {
            val start = pos
            pos++
            while (pos < input.length && (input[pos].isLetterOrDigit() || input[pos] == '_' || input[pos] == '.')) {
                pos++
            }
            return input.substring(start, pos)
        }

        private fun readNumber(): String {
            val start = pos
            pos++
            while (pos < input.length && input[pos].isDigit()) pos++
            return input.substring(start, pos)
        }

        private fun readString(quote: Char): String {
            pos++
            val out = StringBuilder()
            while (pos < input.length && input[pos] != quote) {
                val c = input[pos++]
                if (c == '\\' && pos < input.length) {
                    val escaped = input[pos++]
                    out.append(
                        when (escaped) {
                            'n' -> '\n'
                            'r' -> '\r'
                            't' -> '\t'
                            '\\' -> '\\'
                            '"' -> '"'
                            '\'' -> '\''
                            else -> escaped
                        },
                    )
                } else {
                    out.append(c)
                }
            }
            if (pos < input.length) pos++
            return out.toString()
        }
    }

    private class Parser(
        private val tokens: List<Token>,
        private val fileName: String,
    ) {
        private var pos = 0
        private var packageName = ""

        fun parseFile(): DescriptorProtos.FileDescriptorProto {
            val file = DescriptorProtos.FileDescriptorProto.newBuilder()
                .setName(fileName)
                .setSyntax("proto3")

            while (!eof()) {
                when (peek()) {
                    "syntax" -> skipStatement()
                    "package" -> {
                        consume()
                        packageName = consume().text
                        file.setPackage(packageName)
                        expect(";")
                    }

                    "import" -> parseImport(file)
                    "option", "reserved", "extend", "service" -> skipStatementOrBlock()
                    "message" -> file.addMessageType(parseMessage(emptyList()))
                    "enum" -> file.addEnumType(parseEnum())
                    else -> skipStatementOrBlock()
                }
            }
            return file.build()
        }

        private fun parseImport(file: DescriptorProtos.FileDescriptorProto.Builder) {
            consume()
            if (peek() == "public" || peek() == "weak") consume()
            val dependency = consume()
            if (dependency.stringLiteral) file.addDependency(dependency.text)
            expect(";")
        }

        private fun parseMessage(scope: List<String>): DescriptorProtos.DescriptorProto {
            expect("message")
            val name = consume().text
            val messageScope = scope + name
            val message = DescriptorProtos.DescriptorProto.newBuilder().setName(name)
            expect("{")
            while (!eof() && peek() != "}") {
                when (peek()) {
                    "message" -> message.addNestedType(parseMessage(messageScope))
                    "enum" -> message.addEnumType(parseEnum())
                    "option", "reserved", "extensions" -> skipStatementOrBlock()
                    "oneof" -> parseOneof(message)
                    "map" -> parseMapField(message, messageScope)
                    ";" -> consume()
                    else -> parseField(message)
                }
            }
            expect("}")
            return message.build()
        }

        private fun parseOneof(message: DescriptorProtos.DescriptorProto.Builder) {
            consume()
            val oneofName = consume().text
            val oneofIndex = message.oneofDeclCount
            message.addOneofDecl(DescriptorProtos.OneofDescriptorProto.newBuilder().setName(oneofName))
            expect("{")
            while (!eof() && peek() != "}") {
                if (peek() == "option") {
                    skipStatementOrBlock()
                } else if (peek() == ";") {
                    consume()
                } else {
                    val field = parseFieldBuilder(labelFromToken = null).setOneofIndex(oneofIndex)
                    message.addField(field)
                }
            }
            expect("}")
        }

        private fun parseEnum(): DescriptorProtos.EnumDescriptorProto {
            expect("enum")
            val enum = DescriptorProtos.EnumDescriptorProto.newBuilder().setName(consume().text)
            expect("{")
            while (!eof() && peek() != "}") {
                when (peek()) {
                    "option", "reserved" -> skipStatementOrBlock()
                    ";" -> consume()
                    else -> {
                        val name = consume().text
                        expect("=")
                        val number = consume().text.toInt()
                        if (peek() == "[") skipBracketed()
                        expect(";")
                        enum.addValue(
                            DescriptorProtos.EnumValueDescriptorProto.newBuilder()
                                .setName(name)
                                .setNumber(number),
                        )
                    }
                }
            }
            expect("}")
            return enum.build()
        }

        private fun parseMapField(
            message: DescriptorProtos.DescriptorProto.Builder,
            scope: List<String>,
        ) {
            expect("map")
            expect("<")
            val keyType = consume().text
            expect(",")
            val valueType = consume().text
            expect(">")
            val fieldName = consume().text
            expect("=")
            val number = consume().text.toInt()
            if (peek() == "[") skipBracketed()
            expect(";")

            val entryName = fieldName.split('_')
                .joinToString("") { it.replaceFirstChar(Char::uppercaseChar) } + "Entry"
            val entry = DescriptorProtos.DescriptorProto.newBuilder()
                .setName(entryName)
                .setOptions(DescriptorProtos.MessageOptions.newBuilder().setMapEntry(true))
                .addField(scalarField("key", 1, keyType, DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL))
                .addField(mapValueField(valueType))
                .build()
            message.addNestedType(entry)

            val typeName = "." + (listOf(packageName).filter { it.isNotBlank() } + scope + entryName).joinToString(".")
            message.addField(
                DescriptorProtos.FieldDescriptorProto.newBuilder()
                    .setName(fieldName)
                    .setNumber(number)
                    .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_REPEATED)
                    .setType(DescriptorProtos.FieldDescriptorProto.Type.TYPE_MESSAGE)
                    .setTypeName(typeName),
            )
        }

        private fun parseField(message: DescriptorProtos.DescriptorProto.Builder) {
            message.addField(parseFieldBuilder(labelFromToken = null))
        }

        private fun parseFieldBuilder(
            labelFromToken: DescriptorProtos.FieldDescriptorProto.Label?,
        ): DescriptorProtos.FieldDescriptorProto.Builder {
            var label = labelFromToken
            val first = consume().text
            val type = if (first == "optional" || first == "repeated" || first == "required") {
                label = when (first) {
                    "repeated" -> DescriptorProtos.FieldDescriptorProto.Label.LABEL_REPEATED
                    "required" -> DescriptorProtos.FieldDescriptorProto.Label.LABEL_REQUIRED
                    else -> DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL
                }
                consume().text
            } else {
                first
            }
            val name = consume().text
            expect("=")
            val number = consume().text.toInt()
            if (peek() == "[") skipBracketed()
            expect(";")

            val field = DescriptorProtos.FieldDescriptorProto.newBuilder()
                .setName(name)
                .setNumber(number)
                .setLabel(label ?: DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)

            val scalarType = scalarType(type)
            if (scalarType != null) {
                field.type = scalarType
            } else {
                field.typeName = type
            }
            return field
        }

        private fun scalarField(
            name: String,
            number: Int,
            typeName: String,
            label: DescriptorProtos.FieldDescriptorProto.Label,
        ): DescriptorProtos.FieldDescriptorProto {
            val type = scalarType(typeName)
                ?: throw MalformedRecordException("map key type '$typeName' is not a scalar protobuf type")
            return DescriptorProtos.FieldDescriptorProto.newBuilder()
                .setName(name)
                .setNumber(number)
                .setLabel(label)
                .setType(type)
                .build()
        }

        private fun mapValueField(valueType: String): DescriptorProtos.FieldDescriptorProto {
            val field = DescriptorProtos.FieldDescriptorProto.newBuilder()
                .setName("value")
                .setNumber(2)
                .setLabel(DescriptorProtos.FieldDescriptorProto.Label.LABEL_OPTIONAL)
            val scalarType = scalarType(valueType)
            if (scalarType != null) {
                field.type = scalarType
            } else {
                field.typeName = valueType
            }
            return field.build()
        }

        private fun scalarType(type: String): DescriptorProtos.FieldDescriptorProto.Type? =
            when (type) {
                "double" -> DescriptorProtos.FieldDescriptorProto.Type.TYPE_DOUBLE
                "float" -> DescriptorProtos.FieldDescriptorProto.Type.TYPE_FLOAT
                "int32" -> DescriptorProtos.FieldDescriptorProto.Type.TYPE_INT32
                "int64" -> DescriptorProtos.FieldDescriptorProto.Type.TYPE_INT64
                "uint32" -> DescriptorProtos.FieldDescriptorProto.Type.TYPE_UINT32
                "uint64" -> DescriptorProtos.FieldDescriptorProto.Type.TYPE_UINT64
                "sint32" -> DescriptorProtos.FieldDescriptorProto.Type.TYPE_SINT32
                "sint64" -> DescriptorProtos.FieldDescriptorProto.Type.TYPE_SINT64
                "fixed32" -> DescriptorProtos.FieldDescriptorProto.Type.TYPE_FIXED32
                "fixed64" -> DescriptorProtos.FieldDescriptorProto.Type.TYPE_FIXED64
                "sfixed32" -> DescriptorProtos.FieldDescriptorProto.Type.TYPE_SFIXED32
                "sfixed64" -> DescriptorProtos.FieldDescriptorProto.Type.TYPE_SFIXED64
                "bool" -> DescriptorProtos.FieldDescriptorProto.Type.TYPE_BOOL
                "string" -> DescriptorProtos.FieldDescriptorProto.Type.TYPE_STRING
                "bytes" -> DescriptorProtos.FieldDescriptorProto.Type.TYPE_BYTES
                else -> null
            }

        private fun skipStatementOrBlock() {
            while (!eof() && peek() != ";" && peek() != "{") consume()
            if (peek() == "{") skipBlock()
            if (peek() == ";") consume()
        }

        private fun skipStatement() {
            while (!eof() && peek() != ";") consume()
            if (peek() == ";") consume()
        }

        private fun skipBlock() {
            expect("{")
            var depth = 1
            while (!eof() && depth > 0) {
                when (consume().text) {
                    "{" -> depth++
                    "}" -> depth--
                }
            }
        }

        private fun skipBracketed() {
            expect("[")
            var depth = 1
            while (!eof() && depth > 0) {
                when (consume().text) {
                    "[" -> depth++
                    "]" -> depth--
                }
            }
        }

        private fun expect(expected: String) {
            val actual = consume().text
            if (actual != expected) {
                throw MalformedRecordException("invalid protobuf schema: expected '$expected' but found '$actual'")
            }
        }

        private fun consume(): Token {
            if (eof()) throw MalformedRecordException("invalid protobuf schema: unexpected end of input")
            return tokens[pos++]
        }

        private fun peek(): String? = tokens.getOrNull(pos)?.text

        private fun eof(): Boolean = pos >= tokens.size
    }
}
