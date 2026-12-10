/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package streamslab

import java.util.concurrent.CountDownLatch
import org.apache.kafka.streams.KafkaStreams
import org.slf4j.LoggerFactory

private val log = LoggerFactory.getLogger("streamslab")

private val labs: Map<String, () -> Lab> = mapOf(
    "topology" to { TopologyLab() },
    "stateless" to { StatelessLab() },
    "stateful" to { StatefulLab() },
    "windows" to { WindowsLab() },
    "state" to { StateLab() },
    "processor" to { ProcessorLab() },
)

fun main(args: Array<String>) {
    val requested = args.firstOrNull() ?: Config.env("STREAMS_LAB", "stateless")

    if (requested == "seed") {
        Seeder.run(args.drop(1))
        return
    }

    val lab = labs[requested]?.invoke() ?: run {
        System.err.println("unknown lab: $requested")
        System.err.println("labs: ${(labs.keys + "seed").joinToString(" ")}")
        kotlin.system.exitProcess(2)
    }

    val props = Config.properties(lab.name)
    lab.configure(props)

    val topology = lab.topology()

    println()
    println("=== lab: ${lab.name} ===")
    println(lab.intent.trimIndent())
    println()
    // The description is the exercise. Sub-topologies, repartition topics and state
    // stores are all visible here before a single record is read, which is the fastest
    // way to see what an operator actually cost you.
    println("--- topology ---")
    println(topology.describe())

    val streams = KafkaStreams(topology, props)

    streams.setStateListener { newState, oldState ->
        log.info("state {} -> {}", oldState, newState)
    }
    streams.setUncaughtExceptionHandler { throwable ->
        log.error("stream thread died", throwable)
        StreamsUncaughtExceptionResponse.SHUTDOWN_CLIENT
    }

    val latch = CountDownLatch(1)
    Runtime.getRuntime().addShutdownHook(Thread {
        streams.close()
        latch.countDown()
    })

    // Listeners and the query server are registered before start: a restore listener
    // cannot be attached to a running client, and the query server answers 503 until
    // the stores are available anyway.
    lab.onStart(streams)
    streams.start()
    latch.await()
}

private typealias StreamsUncaughtExceptionResponse =
    org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse
