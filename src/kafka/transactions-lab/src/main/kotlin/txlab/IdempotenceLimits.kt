/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package txlab

import java.util.Properties
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.StringSerializer

/**
 * The two duplicates an idempotent producer does not remove.
 *
 * `enable.idempotence=true` is cheap and close to unconditionally worth having,
 * which makes it easy to read as "Kafka will not store the same message twice".
 * It does not mean that. The producer is given a producer id and numbers every
 * batch it sends per partition; the broker drops a batch whose sequence number it
 * has already seen. That deduplicates exactly one thing -- **the producer's own
 * retry of a send it already made** -- and nothing else.
 *
 * Two duplicates fall outside it, and both are in chapter 8's list of what
 * exactly-once does not cover:
 *
 *  * The application calling send() twice. Two calls are two messages with two
 *    sequence numbers. Kafka has no idea they mean the same thing, and no way to
 *    have one.
 *  * A restart. The new producer gets a new producer id, so its sequence numbers
 *    start again and match nothing the broker remembers about the old one.
 *
 * The fix for both is a transaction with a stable transactional.id -- which is the
 * rest of this lab, and the reason it exists.
 */
object IdempotenceLimits {
    private const val VALUE_PREFIX = "idem"

    fun run() {
        println("== what an idempotent producer will not deduplicate ==")
        println("   topic ${Config.topicA}, tag ${Config.runId}")
        println()

        // Same producer, same content, called twice by the application.
        idempotentProducer().use { producer ->
            repeat(2) {
                producer.send(ProducerRecord(Config.topicA, "same-key", "$VALUE_PREFIX-${Config.runId}-twice"))
            }
            producer.flush()
        }
        println("a) one producer, send() called twice with identical content")

        // A restart: a brand new producer, so a brand new producer id.
        idempotentProducer().use { producer ->
            producer.send(ProducerRecord(Config.topicA, "same-key", "$VALUE_PREFIX-${Config.runId}-restart"))
            producer.flush()
        }
        idempotentProducer().use { producer ->
            producer.send(ProducerRecord(Config.topicA, "same-key", "$VALUE_PREFIX-${Config.runId}-restart"))
            producer.flush()
        }
        println("b) two producer instances, each sending the same record once")
        println()

        val all = Drain.topic(Config.topicA, "read_uncommitted").values
        val twice = all.count { it == "$VALUE_PREFIX-${Config.runId}-twice" }
        val restart = all.count { it == "$VALUE_PREFIX-${Config.runId}-restart" }

        println("  records on the topic for a) : $twice")
        println("  records on the topic for b) : $restart")
        println()

        if (twice == 2 && restart == 2) {
            println("RESULT: two of each, as chapter 8 says. Idempotence removes the")
            println("        producer's own retries, not the application's repeated calls")
            println("        and not duplicates across a restart -- a new instance means a")
            println("        new producer id, and the broker has nothing to compare against.")
            println()
            println("Note: a transactional.id is what survives a restart. That is the")
            println("      difference between the idempotent producer and the rest of")
            println("      this lab -- see the fencing scenario for the other half.")
        } else {
            println("RESULT: UNEXPECTED -- expected 2 and 2, got $twice and $restart.")
        }
    }

    /**
     * Deliberately not Config.plainProducer(): this scenario is about idempotence,
     * so it is turned on by name rather than left to the client default, and the
     * comparison stays honest if that default ever changes.
     */
    private fun idempotentProducer(): KafkaProducer<String, String> {
        val props = Properties()
        props[ProducerConfig.BOOTSTRAP_SERVERS_CONFIG] = Config.bootstrapServers
        props[ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java.name
        props[ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java.name
        props[ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG] = true
        props[ProducerConfig.ACKS_CONFIG] = "all"
        Config.applySasl(props)
        return KafkaProducer(props)
    }
}
