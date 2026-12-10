/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package txlab

import org.apache.kafka.clients.producer.ProducerRecord

/**
 * What a transaction that has not finished yet does to the people reading.
 *
 * The abort scenario answers "what happens to writes that were rolled back". This
 * one answers the question before it: what happens while the transaction is still
 * open, and nobody yet knows which way it will go.
 *
 * The records are in the log -- flushed, replicated, acknowledged. But a
 * read_committed consumer cannot be shown them, because showing them would be a
 * guess about an outcome that has not happened. So the broker holds that consumer
 * at the **last stable offset**: the offset of the first record belonging to a
 * transaction that is still in flight. Everything after it is invisible, including
 * records of *other* transactions that committed later.
 *
 * That is the real cost of read_committed, and it is a latency cost rather than a
 * correctness one: a long-running transaction stalls every read_committed consumer
 * on that partition, however much committed data sits behind it.
 */
object OpenTransaction {
    private const val COUNT = 5

    fun run() {
        println("== an open transaction, from the reader's side ==")
        println("   topic ${Config.topicA}, tag ${Config.runId}")
        println()

        val producer = Config.transactionalProducer("${Config.transactionalId}-open")
        producer.initTransactions()
        producer.beginTransaction()
        repeat(COUNT) { i ->
            producer.send(ProducerRecord(Config.topicA, "k$i", "open-${Config.runId}-$i"))
        }
        // Flush, so the records really are at the broker. Without this the test
        // would prove nothing: an unsent batch is invisible for the boring reason
        // that it never left the client.
        producer.flush()
        println("wrote and flushed $COUNT records inside a transaction that is still open")
        println()

        val uncommittedWhileOpen = mine(Drain.topic(Config.topicA, "read_uncommitted"))
        val committedWhileOpen = mine(Drain.topic(Config.topicA, "read_committed"))

        println("  while the transaction is open:")
        println("    read_uncommitted sees : $uncommittedWhileOpen")
        println("    read_committed sees   : $committedWhileOpen")
        println()

        producer.commitTransaction()
        producer.close()
        println("committed")
        println()

        val committedAfter = mine(Drain.topic(Config.topicA, "read_committed"))
        println("  after the commit:")
        println("    read_committed sees   : $committedAfter")
        println()

        if (uncommittedWhileOpen == COUNT && committedWhileOpen == 0 && committedAfter == COUNT) {
            println("RESULT: the records were on the broker the whole time. read_committed")
            println("        was held at the last stable offset until the outcome was known,")
            println("        then saw all $COUNT at once.")
            println()
            println("Note: this is why a long transaction is expensive for readers even when")
            println("      it eventually commits -- the wait is the point, not the rollback.")
        } else {
            println("RESULT: UNEXPECTED -- expected $COUNT / 0 / $COUNT, got")
            println("        $uncommittedWhileOpen / $committedWhileOpen / $committedAfter.")
        }
    }

    /** Only this run's records; the topic keeps what earlier runs left behind. */
    private fun mine(drained: Drained): Int =
        drained.values.count { it.startsWith("open-${Config.runId}-") }
}
