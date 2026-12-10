/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package txlab

import java.time.Duration
import org.apache.kafka.common.TopicPartition

/** What one read of a topic found, from the beginning, at a given isolation level. */
data class Drained(val values: List<String>) {
    val count: Int get() = values.size
}

object Drain {
    /**
     * Reads a topic from the beginning and returns every value.
     *
     * It assigns partitions explicitly and seeks to the beginning rather than joining a
     * group: these scenarios need a repeatable full read, and a group would resume from
     * a committed offset and quietly return nothing the second time.
     *
     * The end is decided by endOffsets rather than by an empty poll, because a
     * read_committed consumer legitimately returns empty polls while it skips over
     * aborted records -- treating that as end-of-topic would report "nothing was
     * written" when the truth is "nothing was committed", which is the distinction the
     * whole scenario is about.
     */
    fun topic(topic: String, isolation: String, timeoutMs: Long = 15_000): Drained {
        Config.consumer(isolation, "tx-lab-drain-${System.nanoTime()}").use { consumer ->
            val partitions = consumer.partitionsFor(topic)
                .map { TopicPartition(it.topic(), it.partition()) }
            consumer.assign(partitions)
            consumer.seekToBeginning(partitions)

            // With read_committed this is the last stable offset, so it already accounts
            // for open transactions.
            val ends = consumer.endOffsets(partitions)
            val values = mutableListOf<String>()
            val deadline = System.currentTimeMillis() + timeoutMs

            while (System.currentTimeMillis() < deadline) {
                if (partitions.all { consumer.position(it) >= (ends[it] ?: 0L) }) break
                val records = consumer.poll(Duration.ofMillis(500))
                for (record in records) values.add(record.value())
            }
            return Drained(values)
        }
    }
}
