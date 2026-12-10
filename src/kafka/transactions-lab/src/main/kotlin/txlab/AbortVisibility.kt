/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package txlab

import org.apache.kafka.clients.producer.ProducerRecord

/**
 * What an aborted transaction looks like to a reader, and why isolation.level decides.
 *
 * An abort does not erase anything. The records were already written to the log and
 * replicated; the broker appends a control record marking the transaction aborted and
 * leaves the data where it is. Whether a consumer then sees those records is entirely
 * the consumer's choice:
 *
 *   read_committed   skips records belonging to aborted transactions, and will not
 *                    read past an open one -- correctness, at the cost of waiting for
 *                    the outcome
 *   read_uncommitted hands over everything in the log, aborted or not -- which is the
 *                    default, and is why "we use transactions" on the write side alone
 *                    guarantees a reader nothing
 *
 * The demo's consumers run read_committed, and this is the failure it buys protection
 * against: acting on a write that was never committed.
 */
object AbortVisibility {
    private const val COUNT = 5

    fun run() {
        println("== abort visibility: the same log, two isolation levels ==")
        println()

        val producer = Config.transactionalProducer("${Config.transactionalId}-abort")
        producer.initTransactions()

        producer.beginTransaction()
        repeat(COUNT) { i ->
            producer.send(ProducerRecord(Config.topicB, "abort", "aborted-${Config.runId}-$i"))
        }
        // flush() before aborting, or the scenario proves nothing. send() only buffers,
        // and abortTransaction() drops whatever is still in the accumulator -- so
        // without this the records never reach the log at all, and read_uncommitted
        // finds nothing to show. The point here is that an abort leaves the records
        // written and merely marks them, so they have to be written first.
        producer.flush()
        producer.abortTransaction()
        println("wrote $COUNT records inside a transaction, flushed them, then aborted it")

        producer.beginTransaction()
        repeat(COUNT) { i ->
            producer.send(ProducerRecord(Config.topicB, "commit", "committed-${Config.runId}-$i"))
        }
        producer.commitTransaction()
        producer.close()
        println("wrote $COUNT more inside a second transaction, and committed that one")
        println()

        val committed = Drain.topic(Config.topicB, "read_committed").values
        val uncommitted = Drain.topic(Config.topicB, "read_uncommitted").values

        val abortedSeenByCommitted = committed.count { it.startsWith("aborted-${Config.runId}-") }
        val abortedSeenByUncommitted = uncommitted.count { it.startsWith("aborted-${Config.runId}-") }
        val committedSeenByCommitted = committed.count { it.startsWith("committed-${Config.runId}-") }

        println("  isolation.level      aborted records seen   committed records seen")
        println("  -----------------    --------------------   ----------------------")
        println("  read_committed       %-20d   %d".format(abortedSeenByCommitted, committedSeenByCommitted))
        println("  read_uncommitted     %-20d   %d".format(
            abortedSeenByUncommitted, uncommitted.count { it.startsWith("committed-${Config.runId}-") }))
        println()

        if (abortedSeenByCommitted == 0 && abortedSeenByUncommitted == COUNT &&
            committedSeenByCommitted == COUNT) {
            println("RESULT: the aborted records are still in the log -- read_uncommitted")
            println("        returns all $COUNT of them -- and read_committed skips exactly")
            println("        those while keeping every committed one. The abort changed")
            println("        what may be read, not what was written.")
        } else {
            println("RESULT: UNEXPECTED -- see the counts above.")
        }
    }
}
