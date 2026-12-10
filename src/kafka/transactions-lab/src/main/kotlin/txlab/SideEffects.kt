/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package txlab

import java.io.File
import org.apache.kafka.clients.producer.ProducerRecord

/**
 * The edge of the guarantee: chapter 8's list of what transactions do not solve.
 *
 * The chapter names five. Two of them are things a transaction does and a test can
 * therefore watch it fail to do:
 *
 *   a side effect performed inside a transaction is not undone when the transaction
 *   aborts -- the email was sent, the API was called, the row was written, and the
 *   rollback reaches none of them
 *
 *   a reader that does not ask for read_committed is handed the rolled-back records
 *   anyway, and acts on them -- so "the writers use transactions" is a statement about
 *   the writers only
 *
 * The other three -- Kafka to a database, database to Kafka to a database, and copying
 * between clusters -- are not behaviours to catch in the act. They are the absence of a
 * capability: there is no API that would enrol a database in a Kafka transaction, so
 * there is nothing to call and watch fail. This scenario names them and says what is
 * used instead, rather than staging a fake version of them.
 *
 * The stand-in for "the external system" is a file. That is a substitution, and the
 * point survives it: the file is outside Kafka, the abort does not reach it, and it is
 * still there afterwards to be counted.
 */
object SideEffects {
    private const val COUNT = 5

    private val logFile = File(Config.env("TX_LAB_SIDE_EFFECT_LOG", "/tmp/tx-lab-side-effects.log"))

    fun run() {
        println("== what an abort cannot reach ==")
        println()

        val producer = Config.transactionalProducer("${Config.transactionalId}-side")
        producer.initTransactions()
        producer.beginTransaction()
        repeat(COUNT) { i ->
            producer.send(ProducerRecord(Config.topicA, "side", "sideeffect-${Config.runId}-$i"))
            // The external effect, performed in the middle of the transaction exactly as
            // an application would: notify someone, call an API, write a row.
            notifyExternalSystem("order ${Config.runId}-$i confirmed")
        }
        producer.flush()
        producer.abortTransaction()
        producer.close()
        println("inside one transaction: $COUNT records sent, and $COUNT external effects")
        println("performed alongside them. Then the transaction was aborted.")
        println()

        val visible = Drain.topic(Config.topicA, "read_committed").values
            .count { it.startsWith("sideeffect-${Config.runId}-") }
        val standing = externalEffects()

        println("  Kafka records visible at read_committed : $visible")
        println("  external effects still standing         : $standing")
        println()
        if (visible == 0 && standing == COUNT) {
            println("RESULT: the abort rolled back the half of the work that was Kafka's and")
            println("        left the other half done. A transaction is a statement about a")
            println("        log, not about the world -- so any effect outside it has to be")
            println("        idempotent, deferred until after the commit, or reversible by")
            println("        hand.")
        } else {
            println("RESULT: UNEXPECTED -- $COUNT effects and 0 visible records were expected.")
        }
        println()

        downstreamReaders()
        println()
        theOtherThree()
    }

    /**
     * The pub/sub item: the same aborted records, read by a consumer that did not ask for
     * isolation. read_uncommitted is the default, so this is what a downstream team gets
     * by not knowing there was a decision to make.
     */
    private fun downstreamReaders() {
        println("== who reads records that were rolled back ==")

        val prefix = "sideeffect-${Config.runId}-"
        val careful = Drain.topic(Config.topicA, "read_committed").values.count { it.startsWith(prefix) }
        val oblivious = Drain.topic(Config.topicA, "read_uncommitted").values.count { it.startsWith(prefix) }

        println("  a consumer at read_committed   acted on $careful of them")
        println("  a consumer at read_uncommitted acted on $oblivious of them")
        println()
        if (careful == 0 && oblivious == COUNT) {
            println("RESULT: read_uncommitted is the default, so a downstream consumer gets")
            println("        the rolled-back records unless somebody chose otherwise. The")
            println("        write side using transactions guarantees the read side nothing;")
            println("        isolation.level is where the guarantee is collected.")
        } else {
            println("RESULT: UNEXPECTED -- see the counts above.")
        }
    }

    /**
     * Named rather than staged. Each is a boundary a Kafka transaction cannot span, so
     * there is no call to make that would fail interestingly -- and pretending otherwise
     * would be a test of the pretence.
     */
    private fun theOtherThree() {
        println("== the three that are not behaviours to catch ==")
        println()
        println("  Kafka -> a database")
        println("    No API enrols Postgres in a Kafka transaction. The chapter's answer is")
        println("    to store the offsets in the database beside the data, so one database")
        println("    transaction commits both -- or to accept at-least-once and make the")
        println("    write idempotent. The demo's accounting consumer is this shape.")
        println()
        println("  a database -> Kafka -> a database")
        println("    A distributed transaction, and Kafka does not speak XA. The outbox")
        println("    pattern is the standard answer: write the event to an outbox table")
        println("    inside the database transaction, and let change data capture carry it")
        println("    to Kafka. The demo's checkout service is this shape.")
        println()
        println("  cluster -> cluster")
        println("    MirrorMaker copies records between clusters at least once; offsets do")
        println("    not mean the same thing on both sides, so a transaction on one cluster")
        println("    says nothing about the other. Chapter 10 is where that lives.")
        println()
        println("  Each is a place the demo does something other than use a transaction,")
        println("  which is the chapter's point arriving as a design decision rather than")
        println("  as a limitation.")
    }

    /**
     * Stands in for the email, the HTTP call, the row in another system. A file, because
     * the claim being tested is that the abort does not reach it -- so it has to be
     * somewhere the abort genuinely cannot go, and has to still be readable afterwards.
     */
    private fun notifyExternalSystem(what: String) {
        logFile.appendText("${Config.runId}\t$what\n")
    }

    private fun externalEffects(): Int =
        if (!logFile.exists()) 0
        else logFile.readLines().count { it.startsWith("${Config.runId}\t") }
}
