/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package txlab

import org.apache.kafka.clients.producer.ProducerRecord

/**
 * Zombie fencing: two producers share one transactional.id, and the broker keeps only
 * the newer one.
 *
 * The failure this defends against is a producer that everyone believed dead -- stalled
 * in GC, partitioned away, its replacement already started -- coming back and finishing
 * a write. Without fencing both incarnations write and the output is duplicated. With a
 * transactional.id the broker stores a producer epoch alongside it, bumps the epoch
 * every time a producer calls initTransactions() with that id, and refuses anything
 * from an older epoch.
 *
 * So the zombie does not merely lose a race: it is told, and it is told at commit time,
 * which is what lets the application notice rather than silently drop the work.
 */
object Fencing {
    fun run() {
        println("== zombie fencing: two producers, one transactional.id ==")
        println("   transactional.id = ${Config.transactionalId}")
        println()

        val original = Config.transactionalProducer(Config.transactionalId)
        original.initTransactions()
        original.beginTransaction()
        original.send(ProducerRecord(Config.topicA, "fencing", "written-by-the-original-${Config.runId}"))
        println("original : began a transaction and sent one record (not committed)")

        // The replacement. Same id, so initTransactions() bumps the epoch -- and, as a
        // side effect, aborts whatever the previous epoch had open.
        val zombie = Config.transactionalProducer(Config.transactionalId)
        zombie.initTransactions()
        println("zombie   : called initTransactions() with the same id -- epoch bumped")
        println()

        print("original : commitTransaction() -> ")
        val fenced =
            try {
                original.commitTransaction()
                println("committed. NOT fenced -- unexpected")
                false
            } catch (e: Exception) {
                println("${e.javaClass.simpleName}")
                println("           \"${e.message}\"")
                true
            } finally {
                runCatching { original.close() }
            }

        // The survivor is still fully functional; fencing removes the old producer, not
        // the id.
        zombie.beginTransaction()
        zombie.send(ProducerRecord(Config.topicA, "fencing", "written-by-the-zombie-${Config.runId}"))
        zombie.commitTransaction()
        zombie.close()
        println("zombie   : committed its own transaction")
        println()

        // Only this run's records: the topic may still hold earlier ones.
        val committed = Drain.topic(Config.topicA, "read_committed").values
            .filter { it.startsWith("written-by-") && it.endsWith(Config.runId) }
        println("committed records on ${Config.topicA}: ${committed.size}")
        committed.forEach { println("  $it") }
        println()

        if (fenced && committed.none { it.contains("original") }) {
            println("RESULT: the older producer was fenced and its write never landed.")
            println("        One transactional.id, one live producer -- the zombie's")
            println("        duplicate is refused by the broker, not by the application.")
        } else {
            println("RESULT: UNEXPECTED -- fencing did not behave as the chapter describes.")
        }
    }
}
