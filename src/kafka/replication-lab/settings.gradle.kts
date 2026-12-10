/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */


// The plugin markers are published to Maven Central as well as the portal, so a
// build behind a proxy that reaches only one of them still resolves.
pluginManagement {
    repositories {
        gradlePluginPortal()
        mavenCentral()
    }
}

rootProject.name = "replication-lab"
