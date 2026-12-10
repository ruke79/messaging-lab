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

// Plain string records on the lab's own topics. Chapter 8 is about what the broker
// guarantees around a write, not about what the write contains, so the payload is kept
// trivial and nothing here needs the demo's protobuf.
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
        jvmTarget.set(JvmTarget.JVM_17)
    }
}

java {
    sourceCompatibility = JavaVersion.VERSION_17
    targetCompatibility = JavaVersion.VERSION_17
}

application {
    mainClass.set("txlab.MainKt")
}

tasks.jar {
    manifest.attributes["Main-Class"] = "txlab.MainKt"
}
