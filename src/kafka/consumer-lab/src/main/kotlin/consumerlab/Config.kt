/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package consumerlab

import java.util.Properties
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer

object Config {
    fun env(name: String, fallback: String): String =
        System.getenv(name)?.takeIf { it.isNotBlank() } ?: fallback

    val bootstrapServers: String = env("KAFKA_ADDR", "kafka:9092")

    /** The lab seeds and reads this. Point it at `orders` to run against the demo. */
    val topic: String = env("CONSUMER_LAB_TOPIC", "consumer-lab.input")

    /**
     * Every record this lab finishes processing is written here, keyed by source
     * partition. It is how the harness tells apart the three outcomes that all look
     * identical from inside a single run: a record processed once, a record processed
     * twice after a rebalance, and a record whose offset was committed but which was
     * never processed at all.
     */
    val processedTopic: String = env("CONSUMER_LAB_PROCESSED_TOPIC", "consumer-lab.processed")

    val group: String = env("CONSUMER_LAB_GROUP", "consumer-lab")
    val model: String = env("CONSUMER_LAB_MODEL", "multi-threaded")
    val instance: String = env("CONSUMER_LAB_INSTANCE", env("HOSTNAME", "instance"))

    /**
     * The article sizes the pool from the CPU core count and assumes eight. Availab-
     * leProcessors reports the container's allowance, which is the number that matters.
     */
    val threads: Int = env("CONSUMER_LAB_THREADS", Runtime.getRuntime().availableProcessors().toString()).toInt()

    // platform or virtual. Only the two pooled models read it; see Workers.
    val executor: String = env("CONSUMER_LAB_EXECUTOR", "platform")

    /** How long one record takes to "process". This is the whole point of the lab. */
    val processingMs: Long = env("CONSUMER_LAB_PROCESSING_MS", "100").toLong()

    /**
     * Uniform jitter added to the processing time. Without it every record in a batch
     * takes the same time and finishes in submission order by luck, which hides the
     * ordering violation the naive model actually has.
     */
    val processingJitterMs: Long = env("CONSUMER_LAB_PROCESSING_JITTER_MS", "50").toLong()

    /** Fraction of records whose processing throws, for the error-handling exercise. */
    val failRate: Double = env("CONSUMER_LAB_FAIL_RATE", "0").toDouble()

    /** retry | dlq | stop -- the three options the article lists. */
    val onError: String = env("CONSUMER_LAB_ON_ERROR", "retry")
    val retryBackoffMs: Long = env("CONSUMER_LAB_RETRY_BACKOFF_MS", "1000").toLong()
    val dlqTopic: String = env("CONSUMER_LAB_DLQ_TOPIC", "consumer-lab.dlq")

    val maxPollRecords: Int = env("CONSUMER_LAB_MAX_POLL_RECORDS", "100").toInt()
    val maxPollIntervalMs: Int = env("CONSUMER_LAB_MAX_POLL_INTERVAL_MS", "300000").toInt()
    val sessionTimeoutMs: Int = env("CONSUMER_LAB_SESSION_TIMEOUT_MS", "45000").toInt()
    val autoOffsetReset: String = env("CONSUMER_LAB_OFFSET_RESET", "earliest")

    /**
     * Only the two comparison models use it. The multi-threaded model cannot: offsets
     * are committed during poll, and poll now runs while records are still being
     * processed, so auto commit would acknowledge work that has not happened.
     */
    val autoCommit: Boolean = env("CONSUMER_LAB_AUTO_COMMIT", "true").toBoolean()

    /** The article hard-codes five seconds. Here it is a knob so you can watch it matter. */
    val commitIntervalMs: Long = env("CONSUMER_LAB_COMMIT_INTERVAL_MS", "5000").toLong()

    /**
     * Turning this off leaves the article's model otherwise intact and removes only
     * KafkaConsumer.pause(). The next poll then returns more records from a partition
     * that is still being processed, a second task starts on it, and per-partition
     * ordering is gone. It is the cheapest way to see what pause() buys.
     */
    val pausePartitions: Boolean = env("CONSUMER_LAB_PAUSE", "true").toBoolean()

    /**
     * Turning this off removes only the ConsumerRebalanceListener. In-flight work on a
     * revoked partition is then neither stopped nor committed, so the consumer that
     * takes the partition over reprocesses from the last periodic commit.
     */
    val rebalanceListener: Boolean = env("CONSUMER_LAB_REBALANCE_LISTENER", "true").toBoolean()

    /** Writing the processed-offset record costs a round trip; skip it for throughput runs. */
    val track: Boolean = env("CONSUMER_LAB_TRACK", "true").toBoolean()

    val reportIntervalMs: Long = env("CONSUMER_LAB_REPORT_INTERVAL_MS", "5000").toLong()

    /** Stops the run after this many records, so a harness step terminates on its own. */
    val stopAfter: Long = env("CONSUMER_LAB_STOP_AFTER", "0").toLong()


    /**
     * SASL settings, when the broker asks for them.
     *
     * Empty by default, so the plaintext demo is untouched. Under
     * `compose.kafka-secure.yaml` the broker authenticates every connection, and a
     * client that offers nothing is not told so -- the broker simply closes the
     * socket, and the Java client retries, logging "Bootstrap broker kafka:9092 ...
     * disconnected" a few times a second forever. The variable names match the ones
     * checkout and kafka-admin.sh already take.
     */
    fun applySasl(props: Properties) {
        val mechanism = env("KAFKA_SASL_MECHANISM", "")
        if (mechanism.isBlank()) return

        val username = env("KAFKA_SASL_USERNAME", "")
        val password = env("KAFKA_SASL_PASSWORD", "")
        props["security.protocol"] = env("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT")
        props["sasl.mechanism"] = mechanism
        // PLAIN is the only mechanism the overlay uses; SCRAM names a different login
        // module, so it is derived from the mechanism rather than hardcoded.
        val module =
            if (mechanism.startsWith("SCRAM")) "org.apache.kafka.common.security.scram.ScramLoginModule"
            else "org.apache.kafka.common.security.plain.PlainLoginModule"
        props["sasl.jaas.config"] =
            """$module required username="$username" password="$password";"""
    }

    fun consumerProperties(): Properties {
        val props = Properties()
        props[ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG] = bootstrapServers
        props[ConsumerConfig.GROUP_ID_CONFIG] = group
        props[ConsumerConfig.CLIENT_ID_CONFIG] = "$group-$instance"
        props[ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG] = StringDeserializer::class.java.name
        props[ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG] = ByteArrayDeserializer::class.java.name
        props[ConsumerConfig.AUTO_OFFSET_RESET_CONFIG] = autoOffsetReset
        props[ConsumerConfig.MAX_POLL_RECORDS_CONFIG] = maxPollRecords
        props[ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG] = maxPollIntervalMs
        props[ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG] = sessionTimeoutMs
        applySasl(props)
        return props
    }

    fun producerProperties(): Properties {
        val props = Properties()
        props[ProducerConfig.BOOTSTRAP_SERVERS_CONFIG] = bootstrapServers
        props[ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java.name
        props[ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java.name
        props[ProducerConfig.ACKS_CONFIG] = "all"
        props[ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG] = true
        applySasl(props)
        return props
    }
}
