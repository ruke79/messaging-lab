/*
 * SPDX-License-Identifier: Apache-2.0
 */

import org.jetbrains.kotlin.gradle.dsl.JvmTarget

plugins {
    kotlin("jvm") version "2.4.10"
    application
    id("java")
    id("idea")
    id("com.gradleup.shadow") version "9.6.0"
}

group = "io.opentelemetry"
version = "1.0"

repositories {
    mavenCentral()
    gradlePluginPortal()
}

dependencies {
    implementation("com.rabbitmq:amqp-client:5.28.0")
    implementation("org.postgresql:postgresql:42.7.9")
    implementation("com.fasterxml.jackson.module:jackson-module-kotlin:2.20.0")
    implementation("org.apache.logging.log4j:log4j-core:2.26.1")
    implementation("org.apache.logging.log4j:log4j-slf4j2-impl:2.26.1")
    implementation("org.slf4j:slf4j-api:2.0.18")
    testImplementation(kotlin("test"))
}

tasks {
    shadowJar {
        duplicatesStrategy = DuplicatesStrategy.INCLUDE
        mergeServiceFiles()
    }
}

tasks.test {
    useJUnitPlatform()
}

kotlin {
    compilerOptions {
        jvmTarget.set(JvmTarget.JVM_17)
    }
}

application {
    mainClass.set("accounting.MainKt")
}

tasks.jar {
    manifest.attributes["Main-Class"] = "accounting.MainKt"
}
