/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package txlab

import org.apache.kafka.clients.producer.ProducerRecord

/**
 * The one thing idempotence cannot do: make a write to two topics all-or-nothing.
 *
 * An idempotent producer removes duplicates caused by its own retries, but each
 * partition is still its own write. Send to two topics and crash between them and the
 * first landed while the second did not -- a state no consumer of either topic can
 * detect. A transaction closes that gap: both records are marked with the same
 * transaction, and a read_committed consumer sees both or neither.
 *
 * The run does it twice, committing once and aborting once, because "both" is only half
 * the guarantee. The abort is what shows there is no partial outcome.
 */
object AtomicWrite {
    fun run() {
        println("== atomic multi-topic write: both, or neither ==")
        println("   topics: ${Config.topicA} and ${Config.topicB}")
        println()

        val producer = Config.transactionalProducer("${Config.transactionalId}-atomic")
        producer.initTransactions()

        producer.beginTransaction()
        producer.send(ProducerRecord(Config.topicA, "atomic", "atomic-commit-A-${Config.runId}"))
        producer.send(ProducerRecord(Config.topicB, "atomic", "atomic-commit-B-${Config.runId}"))
        producer.commitTransaction()
        println("transaction 1: one record to each topic, committed")

        producer.beginTransaction()
        producer.send(ProducerRecord(Config.topicA, "atomic", "atomic-abort-A-${Config.runId}"))
        producer.send(ProducerRecord(Config.topicB, "atomic", "atomic-abort-B-${Config.runId}"))
        // Flushed before aborting so the records really do reach both logs; otherwise
        // "neither topic shows it" could just mean the batches were never sent.
        producer.flush()
        producer.abortTransaction()
        producer.close()
        println("transaction 2: one record to each topic, aborted")
        println()

        val a = Drain.topic(Config.topicA, "read_committed").values
        val b = Drain.topic(Config.topicB, "read_committed").values

        val commitA = a.count { it == "atomic-commit-A-${Config.runId}" }
        val commitB = b.count { it == "atomic-commit-B-${Config.runId}" }
        val abortA = a.count { it == "atomic-abort-A-${Config.runId}" }
        val abortB = b.count { it == "atomic-abort-B-${Config.runId}" }

        println("  read_committed sees")
        println("    ${Config.topicA}: committed=$commitA  aborted=$abortA")
        println("    ${Config.topicB}: committed=$commitB  aborted=$abortB")
        println()

        if (commitA == 1 && commitB == 1 && abortA == 0 && abortB == 0) {
            println("RESULT: the committed transaction is visible on both topics, and the")
            println("        aborted one on neither. There is no state where a reader of")
            println("        one topic sees the write and a reader of the other does not.")
        } else {
            println("RESULT: UNEXPECTED -- a partial outcome would show as a 1 and a 0.")
        }
    }
}
