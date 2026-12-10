/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package consumerlab

import java.util.concurrent.CompletableFuture
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.locks.ReentrantLock
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.slf4j.LoggerFactory

/**
 * One partition's worth of records, processed on a pool thread.
 *
 * This is the article's Task class. Everything about it exists to let the main consumer
 * thread ask two questions without ever touching the consumer from another thread:
 * how far has this task got, and can it be made to stop soon.
 *
 * Three states rather than one flag, because a task can be cancelled before the pool
 * ever picks it up. `submit()` only queues it, and a rebalance can revoke the partition
 * while the task is still sitting in that queue.
 */
class Task(
    private val records: List<ConsumerRecord<String, ByteArray>>,
    private val processor: Processor,
) : Runnable {

    private val log = LoggerFactory.getLogger("consumerlab.task")

    @Volatile private var stopped = false
    @Volatile private var started = false
    @Volatile private var finished = false

    private val completion = CompletableFuture<Long>()
    private val startStopLock = ReentrantLock()

    /**
     * The offset to commit, not the offset last processed: a committed offset is where
     * the next read should begin. The two are one apart and confusing them replays or
     * skips exactly one record per partition per commit.
     */
    private val currentOffset = AtomicLong()

    override fun run() {
        // The article's listing returns from inside the lock without releasing it. Held
        // locks are only ever released here in a finally: the leak is harmless in the
        // article's flow, where stop() is called at most once per task, but it is not a
        // property worth depending on.
        startStopLock.lock()
        try {
            if (stopped) return
            started = true
        } finally {
            startStopLock.unlock()
        }

        try {
            for (record in records) {
                // Checked per record rather than per task. This is the difference
                // between a rebalance waiting for the whole batch and waiting for one
                // record, and it is what keeps onPartitionsRevoked inside
                // max.poll.interval.ms.
                if (stopped) break
                processor.process(record)
                currentOffset.set(record.offset() + 1)
            }
        } catch (e: Exception) {
            // The offset of the record that threw is deliberately not advanced, so it
            // is read again. At-least-once is the guarantee; at-most-once would be the
            // bug.
            log.error("task failed, offsets up to {} stand", currentOffset.get(), e)
            // An abort has to reach the poll loop. Left here it would only kill this
            // task, the partition would be resumed and re-read, and the consumer would
            // livelock on the record instead of stopping as asked.
            if (e is ProcessingAborted) Stats.fatal.compareAndSet(null, e)
        } finally {
            finished = true
            completion.complete(currentOffset.get())
        }
    }

    /** The offset to commit for this task's partition, or 0 if nothing finished yet. */
    fun currentOffset(): Long = currentOffset.get()

    fun isFinished(): Boolean = finished

    /**
     * Asks the task to stop after the record it is on. Returns immediately, so the main
     * thread can stop every revoked partition's task and only then wait for all of them
     * in parallel.
     */
    fun stop() {
        startStopLock.lock()
        try {
            stopped = true
            if (!started) {
                // Never ran, so there is no progress to commit. -1 rather than 0 so the
                // caller can tell "nothing to commit" from a genuine offset.
                finished = true
                completion.complete(-1L)
            }
        } finally {
            startStopLock.unlock()
        }
    }

    fun waitForCompletion(): Long =
        try {
            completion.get()
        } catch (e: Exception) {
            log.warn("waiting for task completion failed", e)
            -1L
        }
}
