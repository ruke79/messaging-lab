/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package txlab

import java.time.Duration
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition

/**
 * Consume-process-produce, the one shape transactions actually cover.
 *
 * The application reads from an input topic, derives something, and writes the result
 * back to Kafka. The risk is between the two: commit the offset first and a crash loses
 * the record; write first and a crash reprocesses it, duplicating the output. Neither
 * ordering is safe, because the offset and the output live in two different places.
 *
 * A transaction makes them one place. sendOffsetsToTransaction() puts the consumer's
 * offset into the same transaction as the output records, so the commit either publishes
 * the output and advances the offset, or does neither.
 *
 * The run deliberately crashes the first attempt after producing but before committing,
 * then retries. If the guarantee holds, the retry does not duplicate the output and no
 * input record is skipped -- the abandoned attempt leaves nothing behind.
 */
object ExactlyOnce {
    private const val COUNT = 6

    fun run() {
        println("== consume-process-produce: output and offset in one transaction ==")
        println("   ${Config.inputTopic} -> ${Config.outputTopic}, group ${Config.groupId}")
        println()

        seedInput()
        println("seeded $COUNT records into ${Config.inputTopic}")

        println()
        println("attempt 1: produce the output, then abandon before committing")
        val processedThenAbandoned = processOnce(commit = false)
        println("           processed $processedThenAbandoned records, transaction aborted")

        println("attempt 2: the same work again, committed this time")
        val processedAndCommitted = processOnce(commit = true)
        println("           processed $processedAndCommitted records, transaction committed")
        println()

        val output = Drain.topic(Config.outputTopic, "read_committed").values
            .filter { it.startsWith("processed:input-${Config.runId}-") }
        val distinct = output.toSet()

        println("  output records visible to read_committed : ${output.size}")
        println("  distinct among them                      : ${distinct.size}")
        println("  duplicates                               : ${output.size - distinct.size}")
        println()

        if (output.size == COUNT && distinct.size == COUNT) {
            println("RESULT: the abandoned attempt left nothing. Its output was never")
            println("        committed, so its offsets never advanced either -- the retry")
            println("        re-read the same records and produced each result once.")
            println("        Exactly once, for this shape.")
        } else {
            println("RESULT: UNEXPECTED -- $COUNT distinct outputs were expected.")
        }
        println()
        println("Note: this holds because both sides of the work are Kafka. The demo's own")
        println("      consumers write to Postgres and to telemetry, which no Kafka")
        println("      transaction can cover -- which is why the demo does not use them.")
    }

    private fun seedInput() {
        Config.plainProducer().use { producer ->
            repeat(COUNT) { i ->
                producer.send(ProducerRecord(Config.inputTopic, "k$i", "input-${Config.runId}-$i"))
            }
            producer.flush()
        }
    }

    /**
     * One consume-process-produce cycle. With commit = false it does everything except
     * commit, then aborts -- which is what a crash between producing and committing
     * amounts to, minus the wait for a session timeout.
     */
    private fun processOnce(commit: Boolean): Int {
        val producer = Config.transactionalProducer("${Config.transactionalId}-eos")
        producer.initTransactions()

        Config.consumer("read_committed", Config.groupId).use { consumer ->
            val partitions = consumer.partitionsFor(Config.inputTopic)
                .map { TopicPartition(it.topic(), it.partition()) }
            consumer.assign(partitions)
            // Explicit assignment plus an explicit seek to the group's committed offset,
            // so a rerun continues where the last committed transaction left it rather
            // than depending on group coordination timing.
            val committed = consumer.committed(partitions.toSet())
            for (partition in partitions) {
                val offset = committed[partition]
                if (offset == null) consumer.seekToBeginning(listOf(partition))
                else consumer.seek(partition, offset.offset())
            }

            producer.beginTransaction()
            var processed = 0
            val next = mutableMapOf<TopicPartition, OffsetAndMetadata>()
            val deadline = System.currentTimeMillis() + 15_000

            while (processed < COUNT && System.currentTimeMillis() < deadline) {
                val records = consumer.poll(Duration.ofMillis(500))
                for (record in records) {
                    producer.send(
                        ProducerRecord(Config.outputTopic, record.key(), "processed:${record.value()}"))
                    next[TopicPartition(record.topic(), record.partition())] =
                        OffsetAndMetadata(record.offset() + 1)
                    processed++
                }
            }

            if (processed > 0) {
                // The offsets go into the transaction, not to the consumer. This is the
                // line that makes the output and the progress one atomic fact.
                producer.sendOffsetsToTransaction(next, consumer.groupMetadata())
            }
            if (commit) producer.commitTransaction() else producer.abortTransaction()
            producer.close()
            return processed
        }
    }
}
