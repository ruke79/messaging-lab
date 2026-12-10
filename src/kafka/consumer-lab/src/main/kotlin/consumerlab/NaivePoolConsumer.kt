/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package consumerlab

import java.time.Duration
import java.util.concurrent.atomic.AtomicBoolean
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.errors.WakeupException
import org.slf4j.LoggerFactory

/**
 * The approach the article names and rejects: hand each record to a thread pool and
 * leave automatic offset commit on.
 *
 * It is here to be measured, not copied. It is fast, it never misses a poll deadline,
 * and it is wrong in two ways the article states and this lab shows numerically:
 *
 *  - records from one partition are processed in parallel, so per-partition order is
 *    gone. Watch maxPerPartition and outOfOrder in the report line.
 *  - auto commit runs inside poll and commits the offsets of the previous poll's
 *    records, whether or not the pool has finished them. Kill the process with work in
 *    flight and those records are never processed and never read again.
 */
class NaivePoolConsumer(producer: org.apache.kafka.clients.producer.KafkaProducer<String, String>?) : Runnable {

    private val log = LoggerFactory.getLogger("consumerlab.naive-pool")

    private val consumer: KafkaConsumer<String, ByteArray>
    private val executor = Workers.newExecutor("worker")
    private val processor = Processor(producer)
    private val stopped = AtomicBoolean(false)

    init {
        val props = Config.consumerProperties()
        props[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG] = Config.autoCommit
        consumer = KafkaConsumer(props)
    }

    private val rebalanceListener = object : ConsumerRebalanceListener {
        override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
            // Only when something is actually taken away. The callback also fires with
            // an empty collection on the first join, and counting that would report a
            // rebalance on every run that never had one.
            if (partitions.isNotEmpty()) Stats.rebalances.incrementAndGet()
            log.info("revoking {}", partitions)
        }

        override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
            Stats.assignedPartitions = consumer.assignment().size
            Stats.forgetOrdering(partitions.map { it.partition() })
            log.info("assigned {} (holding {} partitions)", partitions, Stats.assignedPartitions)
        }
    }

    override fun run() {
        try {
            consumer.subscribe(listOf(Config.topic), rebalanceListener)
            while (!stopped.get()) {
                val records = consumer.poll(Duration.ofMillis(100))

                Stats.recordPoll()

                // One task per record, no grouping, no pause, no offset tracking. The
                // pool's unbounded queue is the other quiet problem: submit() never
                // blocks, so a consumer that outruns its pool grows the queue until the
                // heap is gone.
                for (record in records) {
                    executor.submit {
                        try {
                            processor.process(record)
                        } catch (e: Exception) {
                            // submit() puts the exception in a Future nobody reads, so
                            // without this the consumer keeps polling as if the record
                            // had succeeded -- and its offset is auto committed anyway.
                            log.error("processing {} failed", record.offset(), e)
                            if (e is ProcessingAborted) Stats.fatal.compareAndSet(null, e)
                        }
                    }
                }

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
            // shutdownNow, deliberately. Draining the queue here would hide the defect
            // the model is meant to demonstrate: the offsets of everything still queued
            // have already been committed.
            executor.shutdownNow()
            consumer.close()
        }
    }

    fun stop() {
        stopped.set(true)
        consumer.wakeup()
    }
}
