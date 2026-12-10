/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package consumerlab

import java.util.concurrent.ThreadLocalRandom
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.slf4j.LoggerFactory

class ProcessingFailed(message: String) : RuntimeException(message)

/** Thrown when [Config.onError] is `stop`, to bring the whole consumer down. */
class ProcessingAborted(message: String, cause: Throwable) : RuntimeException(message, cause)

/**
 * The work each record costs. Every model shares this so that a throughput difference
 * between them is a property of the threading model and not of the workload.
 *
 * It stands in for what the article calls "communication with an external system": a
 * wait long enough that the poll loop cannot absorb it, which is the entire reason to
 * consider a multi-threaded consumer in the first place.
 */
class Processor(private val producer: KafkaProducer<String, String>?) {

    private val log = LoggerFactory.getLogger("consumerlab.processor")

    fun process(record: ConsumerRecord<String, ByteArray>) {
        Stats.beginProcessing(record.partition())
        try {
            var attempt = 0
            while (true) {
                attempt++
                try {
                    doWork(record)
                    return
                } catch (e: ProcessingFailed) {
                    Stats.failed.incrementAndGet()
                    when (Config.onError) {
                        // The article's third option, and the one it says the multi-
                        // threaded model makes practical: retry until it works, for as
                        // long as that takes, because the poll loop is not waiting.
                        "retry" -> {
                            Stats.retries.incrementAndGet()
                            log.warn(
                                "{}-{} offset {} failed on attempt {}, retrying in {}ms",
                                record.topic(), record.partition(), record.offset(), attempt,
                                Config.retryBackoffMs,
                            )
                            Thread.sleep(Config.retryBackoffMs)
                        }
                        "dlq" -> {
                            toDlq(record, e)
                            return
                        }
                        "stop" -> throw ProcessingAborted(
                            "${record.topic()}-${record.partition()} offset ${record.offset()}", e,
                        )
                        else -> throw IllegalStateException(
                            "CONSUMER_LAB_ON_ERROR must be retry, dlq or stop, got ${Config.onError}",
                        )
                    }
                }
            }
        } finally {
            // Counted in the finally so that a record abandoned to the DLQ or aborted
            // still leaves the partition's in-flight depth correct; otherwise a single
            // failure would make every later concurrency reading meaningless.
            Stats.endProcessing(record.partition(), record.offset())
        }
    }

    private fun doWork(record: ConsumerRecord<String, ByteArray>) {
        val jitter = if (Config.processingJitterMs > 0) {
            ThreadLocalRandom.current().nextLong(Config.processingJitterMs + 1)
        } else {
            0
        }
        Thread.sleep(Config.processingMs + jitter)

        if (Config.failRate > 0 && ThreadLocalRandom.current().nextDouble() < Config.failRate) {
            throw ProcessingFailed("simulated failure at offset ${record.offset()}")
        }

        // The send is deliberately synchronous. "Processed" has to mean "durably
        // recorded" for the harness to be able to call a missing offset a lost record
        // rather than a record whose acknowledgement was still in a buffer when the
        // container was killed.
        track(record)
    }

    private fun toDlq(record: ConsumerRecord<String, ByteArray>, cause: Exception) {
        Stats.sentToDlq.incrementAndGet()
        log.warn("{}-{} offset {} to the dlq: {}", record.topic(), record.partition(), record.offset(), cause.message)
        producer?.send(
            ProducerRecord(
                Config.dlqTopic,
                "${record.topic()}-${record.partition()}",
                "${record.offset()} ${cause.message}",
            ),
        )?.get()
        // Also recorded as processed. Its offset is about to be committed like any
        // other, so leaving it out would make the harness read a diverted record as a
        // lost one -- which is the opposite of what a dead letter queue is for.
        track(record)
    }

    private fun track(record: ConsumerRecord<String, ByteArray>) {
        producer?.send(
            ProducerRecord(
                Config.processedTopic,
                "${record.topic()}-${record.partition()}",
                "${record.offset()} ${Stats.model} ${Config.instance}",
            ),
        )?.get()
    }
}
