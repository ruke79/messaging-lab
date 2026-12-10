/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package consumerlab

import java.time.Duration
import java.util.concurrent.ExecutorService
import java.util.concurrent.atomic.AtomicBoolean
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener
import org.apache.kafka.clients.consumer.ConsumerRecords
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.WakeupException
import org.slf4j.LoggerFactory

/**
 * The article's model: the main thread polls and never processes, one task per
 * partition runs on a fixed thread pool, and the consumer is touched from the main
 * thread only.
 *
 * The three mechanisms that make it correct, in the order the loop applies them:
 *
 *  1. pause() the partitions whose records were just handed to a task, so the next poll
 *     cannot hand a second task records from the same partition.
 *  2. resume() a partition once its task is finished, and collect the offset that task
 *     reached, so a commit never claims more than was processed.
 *  3. on revocation, stop the tasks for the revoked partitions, wait for the record each
 *     is on, and commit synchronously before the group hands the partitions over.
 *
 * Each is switchable, because the point of the lab is to watch what breaks without it.
 */
class MultiThreadedConsumer(producer: KafkaProducer<String, String>?) : Runnable {

    private val log = LoggerFactory.getLogger("consumerlab.multi-threaded")

    private val consumer: KafkaConsumer<String, ByteArray>
    private val executor: ExecutorService = Workers.newExecutor("task")
    private val processor = Processor(producer)

    private val activeTasks = HashMap<TopicPartition, Task>()
    private val offsetsToCommit = HashMap<TopicPartition, OffsetAndMetadata>()

    private val stopped = AtomicBoolean(false)
    private var lastCommitTime = System.currentTimeMillis()

    init {
        val props = Config.consumerProperties()
        // Not a knob. Auto commit runs inside poll, and poll now runs while records are
        // still being processed, so it would commit work that has not happened. That is
        // the whole reason the article disables it.
        props[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG] = false
        consumer = KafkaConsumer(props)
    }

    private val rebalanceListener = object : ConsumerRebalanceListener {
        override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
            // Only when something is actually taken away. The callback also fires with
            // an empty collection on the first join, and counting that would report a
            // rebalance on every run that never had one.
            if (partitions.isNotEmpty()) Stats.rebalances.incrementAndGet()
            log.info("revoking {}", partitions)

            // 1. Ask every task on a revoked partition to stop. stop() returns at once,
            //    so all of them finish their current record in parallel rather than one
            //    after another.
            val stoppedTasks = HashMap<TopicPartition, Task>()
            for (partition in partitions) {
                activeTasks.remove(partition)?.let { task ->
                    task.stop()
                    stoppedTasks[partition] = task
                }
            }

            // 2. Now wait. This blocks the main consumer thread, which is why stopping
            //    first matters: waiting for whole batches here is what pushes a
            //    rebalance past max.poll.interval.ms and gets the member evicted.
            stoppedTasks.forEach { (partition, task) ->
                val offset = task.waitForCompletion()
                if (offset > 0) offsetsToCommit[partition] = OffsetAndMetadata(offset)
            }

            // 3. Commit only the revoked partitions, and synchronously: the group is
            //    waiting for this callback to return before reassigning them.
            val revokedOffsets = partitions.mapNotNull { partition ->
                offsetsToCommit.remove(partition)?.let { partition to it }
            }.toMap()

            if (revokedOffsets.isNotEmpty()) {
                try {
                    consumer.commitSync(revokedOffsets)
                    log.info("committed {} revoked partition offsets", revokedOffsets.size)
                } catch (e: Exception) {
                    Stats.commitFailures.incrementAndGet()
                    log.warn("failed to commit offsets for revoked partitions", e)
                }
            }
        }

        override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
            Stats.assignedPartitions = consumer.assignment().size
            Stats.forgetOrdering(partitions.map { it.partition() })
            log.info("assigned {} (holding {} partitions)", partitions, Stats.assignedPartitions)
        }
    }

    override fun run() {
        try {
            if (Config.rebalanceListener) {
                consumer.subscribe(listOf(Config.topic), rebalanceListener)
            } else {
                // Without the listener nothing stops in-flight tasks or commits their
                // progress before the partitions move, so whoever picks them up starts
                // from the last periodic commit and reprocesses everything after it.
                log.warn("running without a ConsumerRebalanceListener: rebalances will duplicate work")
                consumer.subscribe(listOf(Config.topic))
            }

            while (!stopped.get()) {
                val records = consumer.poll(Duration.ofMillis(100))
                Stats.recordPoll()
                handleFetchedRecords(records)
                checkActiveTasks()
                commitOffsets()
                if (Stats.fatal.get() != null) {
                    log.error("stopping: processing aborted", Stats.fatal.get())
                    break
                }
                if (Config.stopAfter > 0 && Stats.processed.get() >= Config.stopAfter) {
                    log.info("reached CONSUMER_LAB_STOP_AFTER={}", Config.stopAfter)
                    break
                }
            }
        } catch (we: WakeupException) {
            if (!stopped.get()) throw we
        } finally {
            shutdown()
        }
    }

    private fun handleFetchedRecords(records: ConsumerRecords<String, ByteArray>) {
        if (records.count() == 0) return

        for (partition in records.partitions()) {
            val task = Task(records.records(partition), processor)
            executor.submit(task)
            activeTasks[partition] = task
        }

        // Submitting returned immediately; the tasks may not have started. Pausing here
        // is what stops the next poll from returning more records for a partition that
        // is still in flight.
        if (Config.pausePartitions) {
            consumer.pause(records.partitions())
        }
    }

    private fun checkActiveTasks() {
        val finishedPartitions = ArrayList<TopicPartition>()

        activeTasks.forEach { (partition, task) ->
            if (task.isFinished()) finishedPartitions.add(partition)
            val offset = task.currentOffset()
            if (offset > 0) offsetsToCommit[partition] = OffsetAndMetadata(offset)
        }

        finishedPartitions.forEach { activeTasks.remove(it) }
        if (Config.pausePartitions && finishedPartitions.isNotEmpty()) {
            consumer.resume(finishedPartitions)
        }
    }

    private fun commitOffsets() {
        try {
            val now = System.currentTimeMillis()
            if (now - lastCommitTime < Config.commitIntervalMs) return
            if (offsetsToCommit.isNotEmpty()) {
                // Async, because this runs on the hot path and a commit that misses is
                // corrected by the next one. The synchronous commit is reserved for
                // revocation, where there is no next one.
                consumer.commitAsync(HashMap(offsetsToCommit)) { _, exception ->
                    if (exception != null) {
                        Stats.commitFailures.incrementAndGet()
                        log.warn("async commit failed", exception)
                    }
                }
                offsetsToCommit.clear()
            }
            lastCommitTime = now
        } catch (e: Exception) {
            Stats.commitFailures.incrementAndGet()
            log.error("failed to commit offsets", e)
        }
    }

    private fun shutdown() {
        // Stop first, then wait: the same two-step as revocation, for the same reason.
        activeTasks.values.forEach { it.stop() }
        activeTasks.forEach { (partition, task) ->
            val offset = task.waitForCompletion()
            if (offset > 0) offsetsToCommit[partition] = OffsetAndMetadata(offset)
        }
        if (offsetsToCommit.isNotEmpty()) {
            try {
                consumer.commitSync(HashMap(offsetsToCommit))
            } catch (e: Exception) {
                Stats.commitFailures.incrementAndGet()
                log.warn("final commit failed; those records will be read again", e)
            }
        }
        executor.shutdownNow()
        consumer.close()
    }

    fun stop() {
        stopped.set(true)
        consumer.wakeup()
    }
}
