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
 * The baseline: one thread does everything, in order, and the poll loop waits for it.
 *
 * Nothing here is wrong. Per-partition ordering is free, at-least-once is free, and
 * rebalances need no code at all when auto commit is on. What it cannot do is process a
 * batch that takes longer than max.poll.interval.ms -- the member is then declared dead
 * and the group rebalances underneath it, on every batch, forever.
 */
class ThreadPerConsumer(producer: org.apache.kafka.clients.producer.KafkaProducer<String, String>?) : Runnable {

    private val log = LoggerFactory.getLogger("consumerlab.thread-per-consumer")

    private val consumer: KafkaConsumer<String, ByteArray>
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

                // The loop that defines the model. Records are handled in the order the
                // partition holds them, by the thread that fetched them, and the next
                // poll does not happen until the last one is done.
                for (record in records) {
                    processor.process(record)
                }

                if (!Config.autoCommit && records.count() > 0) {
                    try {
                        consumer.commitSync()
                    } catch (e: Exception) {
                        // A CommitFailedException here is the diagnosis, not a symptom:
                        // it means the partitions were reassigned while this batch was
                        // being processed, because processing outlasted the poll interval.
                        Stats.commitFailures.incrementAndGet()
                        log.warn("commit failed -- the batch outlasted max.poll.interval.ms", e)
                    }
                }

                if (Config.stopAfter > 0 && Stats.processed.get() >= Config.stopAfter) {
                    log.info("reached CONSUMER_LAB_STOP_AFTER={}", Config.stopAfter)
                    break
                }
            }
        } catch (we: WakeupException) {
            if (!stopped.get()) throw we
        } finally {
            consumer.close()
        }
    }

    fun stop() {
        stopped.set(true)
        consumer.wakeup()
    }
}
