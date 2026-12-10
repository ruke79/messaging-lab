/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package consumerlab

import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord

/**
 * Fills the input topic with a known number of records so that a run has a definite
 * end and the harness can compare what was written against what was processed.
 *
 * Keys are round-robined over a fixed set rather than made unique, because the ordering
 * guarantee under test is per partition, and a key that only ever appears once cannot
 * be observed out of order.
 */
object Seeder {

    fun run(args: List<String>) {
        val count = args.firstOrNull()?.toIntOrNull() ?: 300
        val keys = args.getOrNull(1)?.toIntOrNull() ?: 30

        KafkaProducer<String, String>(Config.producerProperties()).use { producer ->
            for (i in 0 until count) {
                producer.send(
                    ProducerRecord(Config.topic, "key-${i % keys}", "record-$i"),
                )
            }
            producer.flush()
        }
        println("seeded $count records over $keys keys into ${Config.topic}")
    }
}
