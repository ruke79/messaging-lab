/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package consumerlab

import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import org.apache.kafka.clients.producer.KafkaProducer
import org.slf4j.LoggerFactory

private val log = LoggerFactory.getLogger("consumerlab")

private const val MODELS = "thread-per-consumer naive-pool multi-threaded"

private val intent = mapOf(
    "thread-per-consumer" to """
        One thread polls and processes. Order and at-least-once come for free; a batch
        that outlasts max.poll.interval.ms costs you the group membership.
        Watch: maxPollGapMs against CONSUMER_LAB_MAX_POLL_INTERVAL_MS, and rebalances.
    """,
    "naive-pool" to """
        Every record goes to a thread pool and auto commit is left on. Fast, never misses
        a poll deadline, and wrong: order within a partition is gone and offsets are
        committed before the work is done.
        Watch: maxPerPartition above 1, outOfOrder above 0.
    """,
    "multi-threaded" to """
        The article's model. One task per partition on a fixed pool, the partition paused
        while its task runs, offsets tracked by the task and committed by the main thread,
        and in-flight work stopped and committed on revocation.
        Watch: maxPerPartition stays at 1 while maxPollGapMs stays small.
    """,
)

fun main(args: Array<String>) {
    val command = args.firstOrNull() ?: "run"

    if (command == "seed") {
        Seeder.run(args.drop(1))
        return
    }

    // Chapter 4's commit semantics live beside the threading models rather than being
    // one of them: they run on their own topic and never touch the input.
    if (command == "commits") {
        Commits.run(args.drop(1))
        return
    }

    val model = if (command == "run") args.getOrNull(1) ?: Config.model else Config.model
    if (model !in intent) {
        System.err.println("unknown model: $model")
        System.err.println("models: $MODELS")
        kotlin.system.exitProcess(2)
    }

    // Recorded before anything can label a record with it: the model can come from the
    // command line as well as from the environment, and only one of them is running.
    Stats.model = model

    val producer = if (Config.track) KafkaProducer<String, String>(Config.producerProperties()) else null

    val consumer: Runnable = when (model) {
        "thread-per-consumer" -> ThreadPerConsumer(producer)
        "naive-pool" -> NaivePoolConsumer(producer)
        else -> MultiThreadedConsumer(producer)
    }

    println()
    println("=== model: $model ===")
    println(intent.getValue(model).trimIndent())
    println()
    println(settings())
    println()

    val reporter = Executors.newSingleThreadScheduledExecutor { r ->
        Thread(r, "reporter").apply { isDaemon = true }
    }
    reporter.scheduleAtFixedRate(
        { log.info(Stats.line()) },
        Config.reportIntervalMs, Config.reportIntervalMs, TimeUnit.MILLISECONDS,
    )

    val done = CountDownLatch(1)
    Runtime.getRuntime().addShutdownHook(
        Thread {
            when (consumer) {
                is ThreadPerConsumer -> consumer.stop()
                is NaivePoolConsumer -> consumer.stop()
                is MultiThreadedConsumer -> consumer.stop()
            }
            // Bounded, because the hook runs on SIGTERM and Docker follows it with
            // SIGKILL after ten seconds. A hook that outlasts that window is not a
            // graceful shutdown, it is a killed process with extra steps.
            done.await(8, TimeUnit.SECONDS)
        },
    )

    try {
        consumer.run()
    } finally {
        done.countDown()
        producer?.close()
        reporter.shutdownNow()
        // Printed rather than logged: this line is the result of the run, and the
        // harness reads it off the container's output.
        println()
        println("FINAL ${Stats.line()}")
    }
}

private fun settings(): String = listOf(
    "topic=${Config.topic}",
    "group=${Config.group}",
    "executor=${Workers.describe()}",
    "processingMs=${Config.processingMs}+0..${Config.processingJitterMs}",
    "maxPollRecords=${Config.maxPollRecords}",
    "maxPollIntervalMs=${Config.maxPollIntervalMs}",
    "autoCommit=${Config.autoCommit}",
    "commitIntervalMs=${Config.commitIntervalMs}",
    "pause=${Config.pausePartitions}",
    "rebalanceListener=${Config.rebalanceListener}",
    "failRate=${Config.failRate}",
    "onError=${Config.onError}",
    "track=${Config.track}",
).joinToString(" ")
