plugins {
    alias(libs.plugins.kotlin.jvm)
    `java-library`
}

group = "com.arthenica"
version = "0.1.1"

repositories {
    mavenCentral()
}

kotlin {
    jvmToolchain(21)
}

dependencies {
    // Provided by the Kafka Connect runtime — compile against, do not bundle.
    compileOnly(libs.kafka.connect.api)
    compileOnly(libs.slf4j.api)

    // Bundled into the plugin ZIP.
    implementation(libs.jackson.databind)
    implementation(libs.jackson.kotlin)
    implementation(libs.avro)
    implementation(libs.protobuf.java)

    testImplementation(libs.kafka.connect.api)
    testImplementation(libs.kafka.connect.json)
    testImplementation(libs.kafka.clients)
    testImplementation(libs.slf4j.api)
    testImplementation(libs.junit.jupiter)
    testImplementation(libs.mockk)
    testImplementation(libs.assertj)
    testImplementation(libs.testcontainers.junit)
    testImplementation(libs.testcontainers.kafka)
    testImplementation(libs.wiremock)
    testRuntimeOnly(libs.slf4j.simple)
    testRuntimeOnly(libs.junit.platform.launcher)
}

tasks.test {
    useJUnitPlatform {
        excludeTags("integration")
    }
    testLogging {
        events("passed", "skipped", "failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
}

val integrationTest = tasks.register<Test>("integrationTest") {
    description = "Runs integration tests (Testcontainers + WireMock)."
    group = "verification"
    testClassesDirs = sourceSets.test.get().output.classesDirs
    classpath = sourceSets.test.get().runtimeClasspath
    useJUnitPlatform {
        includeTags("integration")
    }
    testLogging {
        events("passed", "skipped", "failed")
        exceptionFormat = org.gradle.api.tasks.testing.logging.TestExceptionFormat.FULL
    }
    shouldRunAfter(tasks.test)
}

// Generate version.properties so the connector can report the build version.
val buildVersion = version.toString()
val generatedResourcesDir = layout.buildDirectory.dir("generated/resources/version")
val generateVersionProperties = tasks.register<WriteProperties>("generateVersionProperties") {
    destinationFile.set(
        generatedResourcesDir.map {
            it.file("com/arthenica/kafka/feastconnect/sink/version.properties")
        },
    )
    property("version", buildVersion)
}

sourceSets {
    main {
        resources {
            exclude("com/arthenica/kafka/feastconnect/sink/version.properties")
            srcDir(generatedResourcesDir)
        }
    }
}

tasks.processResources {
    dependsOn(generateVersionProperties)
}

val connectPluginZip = tasks.register<Zip>("connectPluginZip") {
    dependsOn(tasks.jar)
    archiveBaseName.set("feast-kafka-connect-sink")
    val rootDir = "feast-kafka-connect-sink-${project.version}"
    into("$rootDir/lib") {
        from(tasks.named("jar"))
        from(configurations.runtimeClasspath)
    }
    into(rootDir) {
        from("README.md")
        from("config/feast-sink-connector.json")
    }
}

tasks.named("build") {
    dependsOn(connectPluginZip)
}

val integrationTestPluginDir = layout.buildDirectory.dir("integration-test-plugin")
val prepareIntegrationTestPlugin = tasks.register<Sync>("prepareIntegrationTestPlugin") {
    dependsOn(connectPluginZip)
    from(zipTree(connectPluginZip.flatMap { it.archiveFile }))
    into(integrationTestPluginDir)
}

integrationTest.configure {
    dependsOn(prepareIntegrationTestPlugin)
    systemProperty("feast.test.plugin.path", integrationTestPluginDir.get().asFile.absolutePath)
}
