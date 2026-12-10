/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package streamslab

import java.util.Properties
import org.apache.kafka.streams.KafkaStreams
import org.apache.kafka.streams.Topology

/**
 * One exercise. Each lab owns a topology and, where the point of the exercise is a
 * configuration rather than an operator, the configuration that goes with it.
 */
interface Lab {
    val name: String

    /** What the exercise is meant to show, printed before the topology starts. */
    val intent: String

    fun topology(): Topology

    /** Applied on top of [Config.properties]; used where the config is the lesson. */
    fun configure(props: Properties) {}

    /** Anything that has to happen once the application is running, such as a query server. */
    fun onStart(streams: KafkaStreams) {}
}
