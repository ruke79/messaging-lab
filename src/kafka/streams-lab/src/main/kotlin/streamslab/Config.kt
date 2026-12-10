/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package streamslab

import java.util.Properties
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.StreamsConfig

object Config {
    fun env(name: String, fallback: String): String =
        System.getenv(name)?.takeIf { it.isNotBlank() } ?: fallback

    val bootstrapServers: String = env("KAFKA_ADDR", "kafka:9092")
    val ordersTopic: String = env("KAFKA_TOPIC", "orders")

    val enrichedTopic: String = env("STREAMS_LAB_TOPIC_ENRICHED", "orders.enriched")
    val alertsTopic: String = env("STREAMS_LAB_TOPIC_ALERTS", "orders.alerts")
    val revenueTopic: String = env("STREAMS_LAB_TOPIC_REVENUE", "orders.revenue.by-product")
    val perMinuteTopic: String = env("STREAMS_LAB_TOPIC_PER_MINUTE", "orders.revenue.by-minute")
    val sessionsTopic: String = env("STREAMS_LAB_TOPIC_SESSIONS", "orders.sessions")
    val settledTopic: String = env("STREAMS_LAB_TOPIC_SETTLED", "orders.settled")
    val statsTopic: String = env("STREAMS_LAB_TOPIC_STATS", "orders.stats")
    val productsTopic: String = env("STREAMS_LAB_TOPIC_PRODUCTS", "products")
    val paymentsTopic: String = env("STREAMS_LAB_TOPIC_PAYMENTS", "payments")
    val currencyTopic: String = env("STREAMS_LAB_TOPIC_CURRENCY", "currency-rates")

    val queryPort: Int = env("STREAMS_LAB_QUERY_PORT", "7000").toInt()

    // The book's threshold for "this order is worth reacting to". Everything the labs
    // call high value is decided here so that one number explains every branch.
    val highValueThreshold: Double = env("STREAMS_LAB_HIGH_VALUE", "500").toDouble()

    /**
     * The base configuration every lab starts from. Each lab may override entries;
     * `application.id` is always derived from the lab name so that switching labs never
     * reuses another lab's consumer group, offsets or state directory.
     */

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

    fun properties(labName: String): Properties {
        val props = Properties()
        props[StreamsConfig.APPLICATION_ID_CONFIG] = "streams-lab-$labName"
        props[StreamsConfig.BOOTSTRAP_SERVERS_CONFIG] = bootstrapServers
        props[StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG] = Serdes.String()::class.java.name
        props[StreamsConfig.NUM_STREAM_THREADS_CONFIG] = env("STREAMS_LAB_THREADS", "1").toInt()
        props[StreamsConfig.STATE_DIR_CONFIG] = env("STREAMS_LAB_STATE_DIR", "/tmp/streams-lab")

        // A fresh lab run should see the orders that are already in the topic, otherwise
        // the first exercise prints nothing until new traffic arrives.
        props[ConsumerConfig.AUTO_OFFSET_RESET_CONFIG] = env("STREAMS_LAB_OFFSET_RESET", "earliest")

        // Kafka Streams creates its own repartition and changelog topics, and asking for
        // more replicas than there are brokers means they are never created and the
        // application does not start. One is the default, matching the single-broker
        // demo; on compose.kafka-cluster.yaml set STREAMS_LAB_REPLICATION_FACTOR=3 so the
        // lab's internal state is replicated like everything else there.
        props[StreamsConfig.REPLICATION_FACTOR_CONFIG] =
            env("STREAMS_LAB_REPLICATION_FACTOR", "1").toInt()

        // Without this, an instance has no address to advertise and
        // metadataForAllStreamsClients returns nothing -- so /instances is empty and a
        // real deployment has no way to route a query for a key it does not hold.
        props[StreamsConfig.APPLICATION_SERVER_CONFIG] =
            "${env("STREAMS_LAB_HOST", java.net.InetAddress.getLocalHost().hostName)}:$queryPort"

        // A stream-table join processes whichever side has the older record. When the
        // table's partition is momentarily empty, this is how long a task waits for it
        // before going ahead with the stream side alone -- which for an inner join means
        // dropping the record.
        props[StreamsConfig.MAX_TASK_IDLE_MS_CONFIG] =
            env("STREAMS_LAB_MAX_TASK_IDLE_MS", "5000").toLong()

        applySasl(props)
        return props
    }
}
