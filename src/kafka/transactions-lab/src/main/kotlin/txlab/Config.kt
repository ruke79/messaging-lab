/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package txlab

import java.util.Properties
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer

object Config {
    fun env(name: String, fallback: String): String =
        System.getenv(name)?.takeIf { it.isNotBlank() } ?: fallback

    val bootstrapServers: String = env("KAFKA_ADDR", "kafka:9092")

    /** Written inside a transaction; the second one exists so a commit can span two. */
    val topicA: String = env("TX_LAB_TOPIC_A", "tx-lab.a")
    val topicB: String = env("TX_LAB_TOPIC_B", "tx-lab.b")

    /** Input and output for the consume-process-produce scenario. */
    val inputTopic: String = env("TX_LAB_INPUT_TOPIC", "tx-lab.input")
    val outputTopic: String = env("TX_LAB_OUTPUT_TOPIC", "tx-lab.output")

    /**
     * The performance scenario's own topic. It is kept away from the others because it
     * writes thousands of records, and every scenario that counts its own would then be
     * reading past all of them.
     */
    val perfTopic: String = env("TX_LAB_PERF_TOPIC", "tx-lab.perf")

    /**
     * The id two producers deliberately share in the fencing scenario. It is what the
     * broker uses to recognise a restarted producer as the same one and fence the
     * older incarnation, so it is the whole point of that experiment.
     */
    val transactionalId: String = env("TX_LAB_TRANSACTIONAL_ID", "tx-lab-producer")

    val groupId: String = env("TX_LAB_GROUP", "tx-lab-eos")

    /**
     * A tag unique to this run, written into every record and used to filter what is
     * read back.
     *
     * Without it the scenarios count records left by earlier runs and report nonsense:
     * the eos scenario seeds the same six values each time, so a second run on the same
     * topics finds twelve records with six distinct values and calls that six
     * duplicates -- a failure that is really just leftovers. Tagging makes every run
     * self-contained, so `reset` becomes housekeeping rather than a correctness
     * requirement.
     */
    val runId: String = java.lang.Long.toString(System.currentTimeMillis(), 36)

    /**
     * SASL settings, when the broker asks for them. Empty by default so the plaintext
     * demo is untouched; under compose.kafka-secure.yaml a client that offers nothing
     * is not told so -- the broker just closes the socket -- so the same three
     * variables checkout and the other labs take are honoured here too.
     */
    fun applySasl(props: Properties) {
        props.putAll(
            saslProperties(
                mechanism = env("KAFKA_SASL_MECHANISM", ""),
                username = env("KAFKA_SASL_USERNAME", ""),
                password = env("KAFKA_SASL_PASSWORD", ""),
                protocol = env("KAFKA_SECURITY_PROTOCOL", "SASL_PLAINTEXT"),
            )
        )
    }

    /**
     * The SASL settings a given mechanism implies, or nothing at all when no mechanism
     * is configured. Split out from the environment so it can be tested: an empty
     * mechanism must yield an empty map, since adding SASL properties to a client
     * talking to the plaintext demo broker stops it connecting.
     */
    fun saslProperties(
        mechanism: String,
        username: String,
        password: String,
        protocol: String = "SASL_PLAINTEXT",
    ): Map<String, String> {
        if (mechanism.isBlank()) return emptyMap()
        // The login module follows the mechanism rather than being hardcoded, so naming
        // a SCRAM mechanism does not quietly authenticate with PLAIN.
        val module =
            if (mechanism.startsWith("SCRAM")) "org.apache.kafka.common.security.scram.ScramLoginModule"
            else "org.apache.kafka.common.security.plain.PlainLoginModule"
        return mapOf(
            "security.protocol" to protocol,
            "sasl.mechanism" to mechanism,
            "sasl.jaas.config" to """$module required username="$username" password="$password";""",
        )
    }

    /**
     * A transactional producer.
     *
     * transactional.id is what makes it one: setting it turns on idempotence
     * implicitly and gives the broker a name to recognise this producer by across
     * restarts. Everything else here is the durability that transactions assume --
     * acks=all, because a transaction cannot be more durable than the writes inside it.
     */
    fun transactionalProducer(
        id: String,
        /**
         * How long the coordinator waits for this producer to finish a transaction
         * before aborting it on the producer's behalf. Short by default so a fenced
         * producer reports rather than retrying past the scenario; the timeout
         * scenario lowers it further to watch the coordinator step in.
         */
        transactionTimeoutMs: Int = 10_000,
    ): KafkaProducer<String, String> {
        val props = Properties()
        props[ProducerConfig.BOOTSTRAP_SERVERS_CONFIG] = bootstrapServers
        props[ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java.name
        props[ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java.name
        props[ProducerConfig.TRANSACTIONAL_ID_CONFIG] = id
        props[ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG] = true
        props[ProducerConfig.ACKS_CONFIG] = "all"
        props[ProducerConfig.TRANSACTION_TIMEOUT_CONFIG] = transactionTimeoutMs
        props[ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG] = 20_000
        props[ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG] = 10_000
        applySasl(props)
        return KafkaProducer(props)
    }

    /** A plain, non-transactional producer, for seeding the input topic. */
    fun plainProducer(): KafkaProducer<String, String> {
        val props = Properties()
        props[ProducerConfig.BOOTSTRAP_SERVERS_CONFIG] = bootstrapServers
        props[ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java.name
        props[ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java.name
        props[ProducerConfig.ACKS_CONFIG] = "all"
        applySasl(props)
        return KafkaProducer(props)
    }

    /**
     * A consumer at a chosen isolation level. read_committed hides records belonging to
     * transactions that were aborted or are still open; read_uncommitted hands over
     * everything in the log. Comparing the two on the same topic is the whole of the
     * abort-visibility scenario.
     */
    fun consumer(isolation: String, group: String): KafkaConsumer<String, String> {
        val props = Properties()
        props[ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG] = bootstrapServers
        props[ConsumerConfig.GROUP_ID_CONFIG] = group
        props[ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG] = StringDeserializer::class.java.name
        props[ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG] = StringDeserializer::class.java.name
        props[ConsumerConfig.AUTO_OFFSET_RESET_CONFIG] = "earliest"
        props[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG] = false
        props[ConsumerConfig.ISOLATION_LEVEL_CONFIG] = isolation
        applySasl(props)
        return KafkaConsumer(props)
    }
}
