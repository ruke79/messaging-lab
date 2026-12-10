/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package streamslab

import java.time.Duration
import java.time.Instant
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.KafkaStreams
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.Topology
import org.apache.kafka.streams.kstream.Consumed
import org.apache.kafka.streams.kstream.Produced
import org.apache.kafka.streams.processor.PunctuationType
import org.apache.kafka.streams.processor.api.Processor
import org.apache.kafka.streams.processor.api.ProcessorContext
import org.apache.kafka.streams.processor.api.Record
import org.apache.kafka.streams.state.KeyValueStore
import org.apache.kafka.streams.state.Stores

/**
 * Chapter 7. The three things the DSL cannot give you: a function that runs on a
 * schedule rather than on a record, the metadata of the record being processed, and
 * direct access to a state store.
 */
class ProcessorLab : Lab {
    override val name = "processor"

    companion object {
        const val TOTALS_STORE = "running-totals"
    }

    private val streamTimeInterval =
        Duration.ofSeconds(Config.env("STREAMS_LAB_PUNCTUATE_STREAM_SECONDS", "30").toLong())
    private val wallClockInterval =
        Duration.ofSeconds(Config.env("STREAMS_LAB_PUNCTUATE_WALL_SECONDS", "15").toLong())

    override val intent = """
        The same running total as the stateful lab, written with the Processor API and
        mixed back into a DSL topology through process().

        Two punctuators are scheduled, and the difference between them is the whole
        point:

        * STREAM_TIME, every ${streamTimeInterval.seconds}s. Stream time is the highest timestamp
          seen so far, so this one fires only while records are arriving. Stop the
          producer and it stops firing -- which is correct, and is why a window never
          closes on an idle stream.
        * WALL_CLOCK_TIME, every ${wallClockInterval.seconds}s. This one fires whether or not
          anything is happening, because it is driven by the system clock. It is what
          you want for a heartbeat, and what you must not use for anything that has to
          be reproducible on replay.

        Every record also logs its topic, partition and offset from
        context.recordMetadata(), which the DSL never exposes. Note that it is an
        Optional: a record forwarded by a punctuator has no source record behind it, so
        there is nothing to report.
    """

    override fun topology(): Topology {
        val builder = StreamsBuilder()

        builder.addStateStore(
            Stores.keyValueStoreBuilder(
                Stores.persistentKeyValueStore(TOTALS_STORE),
                Serdes.String(),
                LabSerdes.json<ProductRevenue>(),
            ),
        )

        builder
            .stream(Config.enrichedTopic, Consumed.with(Serdes.String(), LabSerdes.json<EnrichedItem>()))
            .process({ RunningTotalProcessor(streamTimeInterval, wallClockInterval) }, TOTALS_STORE)
            .to(Config.statsTopic, Produced.with(Serdes.String(), LabSerdes.json<Snapshot>()))

        return builder.build()
    }

    class RunningTotalProcessor(
        private val streamTimeInterval: Duration,
        private val wallClockInterval: Duration,
    ) : Processor<String, EnrichedItem, String, Snapshot> {

        private lateinit var context: ProcessorContext<String, Snapshot>
        private lateinit var store: KeyValueStore<String, ProductRevenue>

        override fun init(context: ProcessorContext<String, Snapshot>) {
            this.context = context
            this.store = context.getStateStore(TOTALS_STORE)

            context.schedule(streamTimeInterval, PunctuationType.STREAM_TIME) { timestamp ->
                emit("stream-time", timestamp)
            }
            context.schedule(wallClockInterval, PunctuationType.WALL_CLOCK_TIME) { timestamp ->
                emit("wall-clock", timestamp)
            }
        }

        override fun process(record: Record<String, EnrichedItem>) {
            context.recordMetadata().ifPresent { metadata ->
                println("record ${record.key()} from ${metadata.topic()}-${metadata.partition()}@${metadata.offset()}")
            }

            val item = record.value()
            val current = store.get(record.key()) ?: ProductRevenue(record.key(), 0, 0, 0.0)
            store.put(
                record.key(),
                current.copy(
                    orders = current.orders + 1,
                    units = current.units + item.quantity,
                    revenue = current.revenue + item.amount,
                ),
            )
        }

        private fun emit(source: String, timestamp: Long) {
            var products = 0
            var orders = 0L
            var revenue = 0.0
            store.all().use { iterator ->
                iterator.forEach {
                    products += 1
                    orders += it.value.orders
                    revenue += it.value.revenue
                }
            }
            if (products == 0) {
                return
            }
            println("punctuate($source) at ${Instant.ofEpochMilli(timestamp)}: $products products, $orders items")
            context.forward(Record(source, Snapshot(source, products, orders, revenue), timestamp))
        }

        override fun close() {}
    }

    override fun onStart(streams: KafkaStreams) {
        QueryServer(streams, Config.queryPort).start()
    }
}
