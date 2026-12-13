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

package com.arthenica.kafka.feastconnect.sink.integration

import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.github.tomakehurst.wiremock.WireMockServer
import com.github.tomakehurst.wiremock.client.WireMock.equalTo
import com.github.tomakehurst.wiremock.client.WireMock.matchingJsonPath
import com.github.tomakehurst.wiremock.client.WireMock.post
import com.github.tomakehurst.wiremock.client.WireMock.postRequestedFor
import com.github.tomakehurst.wiremock.client.WireMock.urlEqualTo
import com.github.tomakehurst.wiremock.core.WireMockConfiguration.options
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.NewTopic
import org.apache.kafka.clients.admin.OffsetSpec
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.AfterAll
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assumptions.assumeTrue
import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.TestInfo
import org.junit.jupiter.api.TestInstance
import org.testcontainers.DockerClientFactory
import org.testcontainers.Testcontainers
import org.testcontainers.containers.GenericContainer
import org.testcontainers.containers.Network
import org.testcontainers.containers.wait.strategy.Wait
import org.testcontainers.images.builder.Transferable
import org.testcontainers.kafka.KafkaContainer
import org.testcontainers.utility.MountableFile
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path
import java.time.Duration
import java.util.UUID
import java.util.concurrent.TimeUnit

/** A packaged plugin, real broker and real Connect worker shared by the tests in one class. */
@TestInstance(TestInstance.Lifecycle.PER_CLASS)
abstract class KafkaConnectWorkerTestSupport {
    protected val mapper = jacksonObjectMapper()
    protected lateinit var feast: WireMockServer
    private lateinit var kafka: KafkaContainer
    private lateinit var worker: GenericContainer<*>
    private lateinit var admin: Admin
    private lateinit var http: HttpClient
    private lateinit var plugin: Path
    private val resources = mutableListOf<AutoCloseable>()
    private val connectors = mutableListOf<TestConnector>()

    protected data class TestConnector(val name: String, val topic: String, val dlq: String, val pushSource: String)

    @BeforeAll
    fun startWorker() {
        assumeTrue(DockerClientFactory.instance().isDockerAvailable, "Docker not available; skipping Connect worker tests")
        plugin = Path.of(checkNotNull(System.getProperty("feast.test.plugin.path")) {
            "Run these tests with ./gradlew integrationTest to prepare the packaged plugin"
        })
        http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build().also { resources.add(it) }
        feast = WireMockServer(options().dynamicPort())
        resources.add(AutoCloseable { feast.stop() })
        feast.start()
        Testcontainers.exposeHostPorts(feast.port())
        val network = Network.newNetwork().also { resources.add(it) }
        kafka = KafkaContainer("apache/kafka:4.3.0")
            .withNetwork(network)
            .withNetworkAliases("kafka")
            .withListener("kafka:19092")
            .also { resources.add(it) }
        kafka.start()
        worker = GenericContainer<Nothing>("apache/kafka:4.3.0").apply {
            withNetwork(network)
            withExposedPorts(8083)
            withEnv("KAFKA_HEAP_OPTS", "-Xms128m -Xmx512m")
            withCopyFileToContainer(MountableFile.forHostPath(plugin), "/opt/connect-plugins")
            withCopyToContainer(Transferable.of(WORKER_CONFIG), "/tmp/worker.properties")
            withCreateContainerCmdModifier { it.withEntrypoint("/opt/kafka/bin/connect-distributed.sh") }
            withCommand("/tmp/worker.properties")
            waitingFor(Wait.forHttp("/connectors").forPort(8083))
            withStartupTimeout(Duration.ofSeconds(90))
        }.also { resources.add(it) }
        worker.start()
        admin = Admin.create(mapOf("bootstrap.servers" to kafka.bootstrapServers)).also { resources.add(it) }
    }

    @AfterEach
    fun saveLogsAndRemoveConnectors(info: TestInfo) {
        val method = info.testMethod.orElseThrow().name.replace(Regex("[^a-zA-Z0-9_-]"), "_")
        val log = plugin.parent.resolve("reports/connect-worker/${javaClass.simpleName}/$method.log")
        Files.createDirectories(log.parent)
        Files.writeString(log, worker.logs)
        for (connector in connectors) {
            val response = request("DELETE", "/connectors/${connector.name}")
            assertThat(response.statusCode()).describedAs(response.body()).isIn(204, 404)
        }
        connectors.clear()
    }

    @AfterAll
    fun stopWorker() {
        var failure: Throwable? = null
        for (resource in resources.asReversed()) {
            try {
                resource.close()
            } catch (error: Exception) {
                if (failure == null) failure = error else failure.addSuppressed(error)
            }
        }
        failure?.let { throw it }
    }

    /** Create input and DLQ topics before registration so tests can preload a complete batch. */
    protected fun newConnector(label: String): TestConnector {
        val name = "$label-${UUID.randomUUID().toString().take(8)}"
        val connector = TestConnector(name, "$name-input", "$name-dlq", "${name}_source")
        admin.createTopics(listOf(NewTopic(connector.topic, 1, 1), NewTopic(connector.dlq, 1, 1)))
            .all().get(30, TimeUnit.SECONDS)
        return connector
    }

    protected fun register(connector: TestConnector, extra: Map<String, String> = emptyMap()) {
        val config = mapOf(
            "connector.class" to "com.arthenica.kafka.feastconnect.sink.connector.FeastSinkConnector",
            "tasks.max" to "1",
            "topics" to connector.topic,
            // Select a connector-specific converter so its schemas.enable override is honored.
            "value.converter" to "org.apache.kafka.connect.json.JsonConverter",
            "value.converter.schemas.enable" to "false",
            "feast.url" to "http://host.testcontainers.internal:${feast.port()}",
            "feast.push.source.name" to connector.pushSource,
            "entity.key.fields" to "trip_id",
            "batch.size" to "500",
            "linger.ms" to "0",
            "request.timeout.ms" to "5000",
            "max.retries" to "3",
            "retry.backoff.ms" to "10",
            "errors.tolerance" to "all",
            "errors.deadletterqueue.topic.name" to connector.dlq,
            "errors.deadletterqueue.topic.replication.factor" to "1",
            "errors.deadletterqueue.context.headers.enable" to "true",
        ) + extra
        connectors.add(connector)
        val response = request("PUT", "/connectors/${connector.name}/config", mapper.writeValueAsString(config))
        assertThat(response.statusCode()).describedAs(response.body()).isEqualTo(201)
    }

    protected fun produce(connector: TestConnector, values: List<ByteArray>) {
        KafkaProducer(mapOf("bootstrap.servers" to kafka.bootstrapServers), StringSerializer(), ByteArraySerializer()).use { producer ->
            for ((index, value) in values.withIndex()) {
                producer.send(ProducerRecord(connector.topic, "$index", value)).get(10, TimeUnit.SECONDS)
            }
        }
    }

    protected fun produceJson(connector: TestConnector, rows: List<Map<String, Any?>>) =
        produce(connector, rows.map(mapper::writeValueAsBytes))

    protected fun awaitCommitted(connector: TestConnector, expected: Long) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60)
        var lastOffset: Long? = null
        while (System.nanoTime() < deadline) {
            val status = request("GET", "/connectors/${connector.name}/status")
            // Registration is acknowledged before the worker publishes its initial status.
            if (status.statusCode() == 404) {
                Thread.sleep(200)
                continue
            }
            assertThat(status.statusCode()).describedAs(status.body()).isEqualTo(200)
            val state = mapper.readTree(status.body())
            assertThat(state.path("connector").path("state").asText())
                .describedAs(status.body()).isNotEqualTo("FAILED")
            assertThat(state.path("tasks").map { it.path("state").asText() })
                .describedAs(status.body()).doesNotContain("FAILED")
            lastOffset = admin.listConsumerGroupOffsets("connect-${connector.name}").partitionsToOffsetAndMetadata()
                .get(5, TimeUnit.SECONDS)[TopicPartition(connector.topic, 0)]?.offset()
            if (lastOffset == expected) {
                assertThat(state.path("connector").path("state").asText()).isEqualTo("RUNNING")
                assertThat(state.path("tasks").map { it.path("state").asText() }).containsExactly("RUNNING")
                return
            }
            Thread.sleep(200)
        }
        throw AssertionError("Timed out waiting for ${connector.name} to commit $expected; last offset=$lastOffset")
    }

    protected fun pushStub(connector: TestConnector) = post(urlEqualTo("/push"))
        .withRequestBody(matchingJsonPath("$.push_source_name", equalTo(connector.pushSource)))

    protected fun pushRequests(connector: TestConnector) = feast.findAll(
        postRequestedFor(urlEqualTo("/push"))
            .withRequestBody(matchingJsonPath("$.push_source_name", equalTo(connector.pushSource))),
    )

    protected fun pushedRows(connector: TestConnector): List<Map<String, JsonNode>> =
        pushRequests(connector).flatMap { request ->
            val df = mapper.readTree(request.bodyAsString).path("df")
            val size = df.path("trip_id").size()
            assertThat(df.properties().map { it.value.size() }).allMatch { it == size }
            (0 until size).map { index -> df.properties().associate { (column, values) -> column to values[index] } }
        }

    protected fun assertDlqSize(connector: TestConnector, expected: Long) {
        val offset = admin.listOffsets(mapOf(TopicPartition(connector.dlq, 0) to OffsetSpec.latest()))
            .all().get(5, TimeUnit.SECONDS).values.single().offset()
        assertThat(offset).describedAs("DLQ end offset for ${connector.name}").isEqualTo(expected)
    }

    /** Read the actual broker's DLQ; the production worker is solely responsible for ingestion. */
    protected fun readDlq(connector: TestConnector, expected: Int): List<ConsumerRecord<String, String>> {
        val records = mutableListOf<ConsumerRecord<String, String>>()
        KafkaConsumer(
            mapOf("bootstrap.servers" to kafka.bootstrapServers, "enable.auto.commit" to "false"),
            StringDeserializer(), StringDeserializer(),
        ).use { consumer ->
            val partition = TopicPartition(connector.dlq, 0)
            consumer.assign(listOf(partition))
            consumer.seekToBeginning(listOf(partition))
            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30)
            while (records.size < expected && System.nanoTime() < deadline) {
                records.addAll(consumer.poll(Duration.ofMillis(200)).toList())
            }
        }
        assertThat(records).hasSize(expected)
        return records
    }

    private fun request(method: String, path: String, body: String? = null): HttpResponse<String> {
        val builder = HttpRequest.newBuilder(URI.create("http://${worker.host}:${worker.getMappedPort(8083)}$path"))
            .timeout(Duration.ofSeconds(10))
        if (body != null) builder.header("Content-Type", "application/json")
        return http.send(
            builder.method(method, body?.let(HttpRequest.BodyPublishers::ofString) ?: HttpRequest.BodyPublishers.noBody()).build(),
            HttpResponse.BodyHandlers.ofString(),
        )
    }

    companion object {
        private val WORKER_CONFIG = """
            bootstrap.servers=kafka:19092
            group.id=connect-integration-worker
            key.converter=org.apache.kafka.connect.storage.StringConverter
            value.converter=org.apache.kafka.connect.json.JsonConverter
            value.converter.schemas.enable=false
            offset.storage.topic=connect-offsets
            offset.storage.replication.factor=1
            config.storage.topic=connect-configs
            config.storage.replication.factor=1
            status.storage.topic=connect-status
            status.storage.replication.factor=1
            offset.flush.interval.ms=1000
            consumer.auto.offset.reset=earliest
            plugin.path=/opt/connect-plugins
            listeners=http://0.0.0.0:8083
        """.trimIndent()
    }
}
