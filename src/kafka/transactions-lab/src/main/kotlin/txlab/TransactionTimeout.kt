/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package txlab

import org.apache.kafka.clients.producer.ProducerRecord

/**
 * Who resolves a transaction when the producer never does.
 *
 * The open-transaction scenario leaves readers stalled at the last stable offset.
 * That would be an unbounded stall if it depended on a process that has crashed,
 * so it does not: `transaction.timeout.ms` is a promise the producer makes about
 * how long it may take, and when it breaks the promise the coordinator aborts on
 * its behalf and the last stable offset moves again.
 *
 * This scenario writes inside a transaction, then abandons it -- no commit, no
 * abort, and deliberately no close(), because closing would abort it cleanly and
 * prove nothing. It then waits for the coordinator to notice.
 *
 * The wait is longer than the timeout itself: the coordinator sweeps for expired
 * transactions on an interval rather than watching each one, so the abort lands
 * somewhere between the timeout and the timeout plus one sweep.
 */
object TransactionTimeout {
    private const val COUNT = 4
    private const val TIMEOUT_MS = 10_000

    fun run() {
        println("== a transaction nobody finishes ==")
        println("   topic ${Config.topicB}, transaction.timeout.ms=$TIMEOUT_MS, tag ${Config.runId}")
        println()

        val producer = Config.transactionalProducer(
            "${Config.transactionalId}-timeout",
            transactionTimeoutMs = TIMEOUT_MS,
        )
        producer.initTransactions()
        producer.beginTransaction()
        repeat(COUNT) { i ->
            producer.send(ProducerRecord(Config.topicB, "k$i", "timeout-${Config.runId}-$i"))
        }
        producer.flush()
        println("wrote and flushed $COUNT records, then walked away from the transaction")
        println()

        val blockedNow = mine(Drain.topic(Config.topicB, "read_committed"))
        val uncommittedNow = mine(Drain.topic(Config.topicB, "read_uncommitted"))
        println("  straight away: read_committed $blockedNow, read_uncommitted $uncommittedNow")

        // Poll rather than sleeping a fixed time, so the scenario reports when the
        // coordinator actually acted instead of assuming a number.
        val deadline = System.currentTimeMillis() + 120_000
        val started = System.currentTimeMillis()
        var released = -1L
        while (System.currentTimeMillis() < deadline) {
            Thread.sleep(2_000)
            // The abort has landed once read_committed is no longer held back. The
            // records themselves stay invisible -- they were rolled back -- so what
            // moves is the last stable offset, not the count.
            if (!stillBlocked()) {
                released = System.currentTimeMillis() - started
                break
            }
        }

        val committedEnd = mine(Drain.topic(Config.topicB, "read_committed"))
        val uncommittedEnd = mine(Drain.topic(Config.topicB, "read_uncommitted"))
        println()
        if (released >= 0) {
            println("  the coordinator aborted it after about ${released / 1000}s")
        } else {
            println("  still not resolved after 120s")
        }
        println("  finally: read_committed $committedEnd, read_uncommitted $uncommittedEnd")
        println()

        if (blockedNow == 0 && uncommittedNow == COUNT && released >= 0 && committedEnd == 0) {
            println("RESULT: the stall is bounded. The producer never came back, the")
            println("        coordinator aborted the transaction once it overran")
            println("        transaction.timeout.ms, and read_committed was released --")
            println("        without ever being shown the $COUNT rolled-back records.")
        } else {
            println("RESULT: UNEXPECTED -- expected 0 / $COUNT while open, an abort, then 0.")
            println("        Got $blockedNow / $uncommittedNow, released=${released}ms, end $committedEnd.")
        }

        // Only now let the client go. Its transaction is already gone, so this is
        // housekeeping rather than part of the experiment.
        runCatching { producer.close() }
    }

    /**
     * True while a read_committed consumer cannot see past this run's records. The
     * open transaction holds the last stable offset in front of them; once it is
     * aborted the offset moves and the drain reaches the end of the log.
     */
    private fun stillBlocked(): Boolean {
        val uncommitted = mine(Drain.topic(Config.topicB, "read_uncommitted", timeoutMs = 5_000))
        return uncommitted == COUNT && lastStableBehind()
    }

    private fun lastStableBehind(): Boolean {
        // A read_committed drain returns as soon as it reaches the last stable
        // offset. While the transaction is open that offset sits before this run's
        // records, so a marker written afterwards outside the transaction is also
        // invisible -- which is the check, since the rolled-back records never
        // become visible either way.
        Config.plainProducer().use { probe ->
            probe.send(ProducerRecord(Config.topicB, "probe", "probe-${Config.runId}"))
            probe.flush()
        }
        val seen = Drain.topic(Config.topicB, "read_committed", timeoutMs = 5_000)
            .values.count { it == "probe-${Config.runId}" }
        return seen == 0
    }

    private fun mine(drained: Drained): Int =
        drained.values.count { it.startsWith("timeout-${Config.runId}-") }
}
