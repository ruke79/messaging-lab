/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */


import org.jetbrains.kotlin.gradle.dsl.JvmTarget

plugins {
    kotlin("jvm") version "2.4.10"
    application
    id("java")
    id("com.gradleup.shadow") version "9.6.0"
}

group = "io.opentelemetry"
version = "1.0"

val kafkaVersion = "4.3.1"

repositories {
    mavenCentral()
    gradlePluginPortal()
}

// No protobuf here, unlike streams-lab. This lab reads offsets and partitions, never
// record values, so it deserializes values as byte arrays -- which means it runs
// unchanged against its own topic or against the demo's protobuf `orders`.
dependencies {
    implementation("org.apache.kafka:kafka-clients:${kafkaVersion}")
    implementation("org.slf4j:slf4j-api:2.0.18")
    implementation("org.apache.logging.log4j:log4j-slf4j2-impl:2.26.1")
    implementation("org.apache.logging.log4j:log4j-core:2.26.1")

    testImplementation(kotlin("test"))
    testImplementation("org.junit.jupiter:junit-jupiter:5.14.1")
    testRuntimeOnly("org.junit.platform:junit-platform-launcher:1.14.1")
}

tasks {
    shadowJar {
        duplicatesStrategy = DuplicatesStrategy.INCLUDE
        mergeServiceFiles()
    }
}

tasks.test {
    useJUnitPlatform()
    testLogging {
        events("passed", "failed", "skipped")
        showStandardStreams = true
    }
}

kotlin {
    compilerOptions {
        // 21, not 17: Thread.ofVirtual and newThreadPerTaskExecutor are JDK 21 API,
        // and this lab is here to measure them. Both images that build it are 21 or
        // newer, so the bytecode floor can be 21 as well.
        jvmTarget.set(JvmTarget.JVM_21)
    }
}

java {
    sourceCompatibility = JavaVersion.VERSION_21
    targetCompatibility = JavaVersion.VERSION_21
}

application {
    mainClass.set("consumerlab.MainKt")
}

tasks.jar {
    manifest.attributes["Main-Class"] = "consumerlab.MainKt"
}
