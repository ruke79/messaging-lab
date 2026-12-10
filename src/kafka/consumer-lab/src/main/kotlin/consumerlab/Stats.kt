/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package consumerlab

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference

/**
 * What the three models are actually compared on.
 *
 * The two numbers that decide whether a threading model is correct are here rather than
 * in the documentation, because both are easy to assert about and hard to believe
 * without measuring:
 *
 *  - `maxPerPartition` answers "did two threads ever work on the same partition at
 *    once", which is exactly the guarantee the single-threaded model gives away for
 *    free and which pause()/resume() is there to buy back.
 *  - `outOfOrder` answers "did a record finish before an earlier one from its own
 *    partition". It is a consequence of the first, and it is what a downstream system
 *    would actually observe.
 *
 * Both are reported by [line], which is the only thing that reads them.
 */
object Stats {
    val processed = AtomicLong()
    val failed = AtomicLong()
    val retries = AtomicLong()
    val sentToDlq = AtomicLong()
    val rebalances = AtomicLong()
    val commitFailures = AtomicLong()

    private val inFlight = ConcurrentHashMap<Int, AtomicInteger>()
    private val maxPerPartition = AtomicInteger()
    private val lastCompleted = ConcurrentHashMap<Int, Long>()
    private val outOfOrder = AtomicLong()

    /** Largest gap ever observed between two consecutive poll() calls, in millis. */
    private val maxPollGap = AtomicLong()
    private val lastPollAt = AtomicLong()

    @Volatile var assignedPartitions: Int = 0

    /**
     * The model actually running, which is not always [Config.model]: it can also come
     * from the command line. Set once by main, and read wherever a record is labelled.
     */
    @Volatile var model: String = Config.model

    /**
     * Set when processing aborts under `CONSUMER_LAB_ON_ERROR=stop`.
     *
     * Processing runs on a pool thread in two of the three models, where a thrown
     * exception is swallowed by the Future and the consumer carries on as if nothing
     * happened -- so "stop the consumer" needs somewhere the poll loop can see it.
     */
    val fatal = AtomicReference<Throwable?>(null)

    private val startedAt = System.currentTimeMillis()

    fun beginProcessing(partition: Int) {
        val depth = inFlight.computeIfAbsent(partition) { AtomicInteger() }.incrementAndGet()
        maxPerPartition.accumulateAndGet(depth, Math::max)
    }

    fun endProcessing(partition: Int, offset: Long) {
        inFlight[partition]?.decrementAndGet()
        processed.incrementAndGet()
        // compute() rather than get-then-put: several threads finish records from the
        // same partition at once in the models that have the defect, and a lost update
        // here would under-report the very thing being measured.
        lastCompleted.compute(partition) { _, previous ->
            if (previous != null && offset < previous) {
                outOfOrder.incrementAndGet()
                previous
            } else {
                offset
            }
        }
    }

    /**
     * Forgets the ordering watermark for partitions that have just been (re)assigned.
     *
     * Without this the metric lies. A consumer that rejoins after being evicted resumes
     * from its last commit and legitimately reprocesses records it has already seen, and
     * every one of those looks like an offset going backwards. Replays are real, but
     * they are what `rebalances` is for; `outOfOrder` is meant to answer the narrower
     * question of whether one partition's records were handled out of order *within* an
     * assignment, which is a property of the threading model alone.
     */
    fun forgetOrdering(partitions: Collection<Int>) {
        partitions.forEach { lastCompleted.remove(it) }
    }

    /** Called at the top of every poll loop iteration. */
    fun recordPoll() {
        val now = System.currentTimeMillis()
        val previous = lastPollAt.getAndSet(now)
        if (previous > 0) maxPollGap.accumulateAndGet(now - previous, Math::max)
    }

    /**
     * The poll gap still open, read live.
     *
     * Both this and maxPollGap are reported, because maxPollGap can only be updated by
     * the poll that *ends* a gap: a consumer currently stalled inside a slow batch keeps
     * reporting the small gap from before it, and the line looks healthy right up until
     * the broker evicts the member. This is the number that crosses
     * max.poll.interval.ms in front of you.
     */
    val sinceLastPollMs: Long
        get() = lastPollAt.get().let { if (it == 0L) 0 else System.currentTimeMillis() - it }

    fun line(): String {
        val elapsed = (System.currentTimeMillis() - startedAt).coerceAtLeast(1)
        val rate = processed.get() * 1000.0 / elapsed
        return buildString {
            append("model=").append(model)
            append(" processed=").append(processed.get())
            append(" rate=").append(String.format("%.1f/s", rate))
            append(" assigned=").append(assignedPartitions)
            append(" maxPerPartition=").append(maxPerPartition.get())
            append(" outOfOrder=").append(outOfOrder.get())
            append(" maxPollGapMs=").append(maxPollGap.get())
            append(" sinceLastPollMs=").append(sinceLastPollMs)
            append(" rebalances=").append(rebalances.get())
            if (commitFailures.get() > 0) append(" commitFailures=").append(commitFailures.get())
            if (failed.get() > 0) append(" failed=").append(failed.get())
            if (retries.get() > 0) append(" retries=").append(retries.get())
            if (sentToDlq.get() > 0) append(" dlq=").append(sentToDlq.get())
        }
    }
}
