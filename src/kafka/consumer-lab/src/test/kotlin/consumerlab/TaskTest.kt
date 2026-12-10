/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package consumerlab

import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import org.apache.kafka.clients.consumer.ConsumerRecord

/**
 * The Task state machine, which is where every subtlety of the article's model lives.
 * These are the cases that are hard to trigger on purpose against a running broker and
 * trivial to get wrong.
 */
class TaskTest {

    private fun records(partition: Int, offsets: LongRange) = offsets.map { offset ->
        ConsumerRecord(Config.topic, partition, offset, "key-$offset", ByteArray(0))
    }

    @Test
    fun `the committed offset is one past the last processed record`() {
        val task = Task(records(0, 10L..14L), Processor(null))
        task.run()

        // Not 14. A committed offset says where to resume, so committing the offset of
        // the last processed record would replay it on every restart.
        assertEquals(15L, task.currentOffset())
        assertTrue(task.isFinished())
    }

    @Test
    fun `a task stopped before the pool reaches it completes with nothing to commit`() {
        val task = Task(records(0, 10L..14L), Processor(null))

        // The rebalance case the article calls out: the partition is revoked while the
        // task is still queued. It has to complete, or waitForCompletion never returns,
        // and it has to complete with no progress, or an unprocessed offset is committed.
        task.stop()
        assertEquals(-1L, task.waitForCompletion())
        assertTrue(task.isFinished())

        // Running it afterwards, as a pool would if it had already dequeued it, must
        // still process nothing.
        task.run()
        assertEquals(0L, task.currentOffset())
    }

    @Test
    fun `stopping mid-flight commits the records that were finished`() {
        val slow = Task(records(0, 0L..49L), Processor(null))
        val pool = Executors.newSingleThreadExecutor()
        try {
            pool.submit(slow)
            // Long enough for a few records at the default 100ms + jitter, short enough
            // that the batch is nowhere near done.
            Thread.sleep(600)
            slow.stop()

            val offset = slow.waitForCompletion()
            assertTrue(offset > 0, "partial progress should be committable, got $offset")
            assertTrue(offset < 50, "the whole batch should not have finished, got $offset")
        } finally {
            pool.shutdownNow()
            pool.awaitTermination(5, TimeUnit.SECONDS)
        }
    }

    @Test
    fun `waitForCompletion returns once, from whichever side completes it`() {
        val task = Task(records(1, 0L..1L), Processor(null))
        task.run()
        assertEquals(2L, task.waitForCompletion())
        // stop() after completion must not block or change the answer: the main thread
        // calls it on revocation without knowing whether the task already finished.
        task.stop()
        assertEquals(2L, task.waitForCompletion())
    }
}
