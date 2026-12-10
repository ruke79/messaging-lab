/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package streamslab

import java.time.Duration
import java.time.Instant
import org.apache.kafka.clients.consumer.ConsumerRecord
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.common.utils.Bytes
import org.apache.kafka.streams.KafkaStreams
import org.apache.kafka.streams.KeyValue
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.Topology
import org.apache.kafka.streams.kstream.Consumed
import org.apache.kafka.streams.kstream.Grouped
import org.apache.kafka.streams.kstream.JoinWindows
import org.apache.kafka.streams.kstream.KStream
import org.apache.kafka.streams.kstream.Materialized
import org.apache.kafka.streams.kstream.Produced
import org.apache.kafka.streams.kstream.Repartitioned
import org.apache.kafka.streams.kstream.SessionWindows
import org.apache.kafka.streams.kstream.StreamJoined
import org.apache.kafka.streams.kstream.Suppressed
import org.apache.kafka.streams.kstream.TimeWindows
import org.apache.kafka.streams.processor.TimestampExtractor
import org.apache.kafka.streams.state.WindowStore
import org.slf4j.LoggerFactory

/**
 * Chapter 5. Three window types over the same stream, and the one thing that decides
 * what any of them do: which clock the records are placed on.
 */
class WindowsLab : Lab {
    override val name = "windows"

    companion object {
        const val PER_MINUTE_STORE = "revenue-by-minute"
        private val log = LoggerFactory.getLogger(WindowsLab::class.java)
    }

    private val suppress = Config.env("STREAMS_LAB_SUPPRESS", "false").toBoolean()
    private val windowSize = Duration.ofSeconds(Config.env("STREAMS_LAB_WINDOW_SECONDS", "60").toLong())
    private val grace = Duration.ofSeconds(Config.env("STREAMS_LAB_GRACE_SECONDS", "10").toLong())

    override val intent = """
        Windowing is grouping by time, and time here means event time: the timestamp on
        the record, not the clock on the wall. The extractor below is what decides that,
        and it falls back to the partition time when a record carries no usable one.

        Stream time only moves forward when records arrive. A window does not close
        because a minute passed; it closes because a record arrived with a timestamp
        past its end plus the grace period. An idle stream leaves the last window open
        forever, which is the single most surprising thing about this chapter.

        Three windows over one stream:

        * Tumbling, ${windowSize.seconds}s with a ${grace.seconds}s grace period: revenue per
          product per minute. Materialized as "$PER_MINUTE_STORE" and queryable at
          /window/$PER_MINUTE_STORE/<product id>.
        * Session, grouped by country: a window that ends when the country goes quiet,
          so its length is decided by the data rather than by the configuration.
        * Sliding join, 5 minutes: line items matched to payments that arrived near them
          in event time. Two records join if their timestamps are within the window of
          each other -- not if they landed in the same fixed bucket.

        STREAMS_LAB_SUPPRESS=${suppress}. With suppression off, every update to a window is
        emitted as it happens, so a window produces many records. With it on, a window
        produces exactly one record, when it closes -- but only once a later record has
        pushed stream time past it. Run it both ways.
    """

    /**
     * The book's pattern: prefer the embedded event time, fall back to something sane
     * rather than throwing, and say so when the fallback is used.
     */
    class OrderTimestampExtractor : TimestampExtractor {
        override fun extract(record: ConsumerRecord<Any, Any>, partitionTime: Long): Long {
            val timestamp = record.timestamp()
            if (timestamp >= 0) {
                return timestamp
            }
            log.warn("record on {} has no timestamp; using partition time", record.topic())
            return partitionTime
        }
    }

    override fun topology(): Topology {
        val builder = StreamsBuilder()

        val itemConsumed = Consumed.with(Serdes.String(), LabSerdes.json<EnrichedItem>())
            .withTimestampExtractor(OrderTimestampExtractor())

        val items: KStream<String, EnrichedItem> = builder.stream(Config.enrichedTopic, itemConsumed)

        tumbling(items)
        sessions(items)
        windowedJoin(builder, items)

        return builder.build()
    }

    /** Revenue per product per minute, aligned to the epoch and never overlapping. */
    private fun tumbling(items: KStream<String, EnrichedItem>) {
        val windows = TimeWindows.ofSizeAndGrace(windowSize, grace)

        var table = items
            .groupByKey(Grouped.with(Serdes.String(), LabSerdes.json<EnrichedItem>()))
            .windowedBy(windows)
            .aggregate(
                { WindowedRevenue("", "", "", 0, 0.0) },
                { productId, item, total ->
                    total.copy(productId = productId, orders = total.orders + 1, revenue = total.revenue + item.amount)
                },
                Materialized.`as`<String, WindowedRevenue, WindowStore<Bytes, ByteArray>>(PER_MINUTE_STORE)
                    .withKeySerde(Serdes.String())
                    .withValueSerde(LabSerdes.json<WindowedRevenue>()),
            )

        if (suppress) {
            table = table.suppress(Suppressed.untilWindowCloses(Suppressed.BufferConfig.unbounded()))
        }

        table
            .toStream()
            .map { windowedKey, value ->
                val start = Instant.ofEpochMilli(windowedKey.window().start())
                val end = Instant.ofEpochMilli(windowedKey.window().end())
                println("[$start .. $end) ${windowedKey.key()} -> ${"%.2f".format(value.revenue)}")
                KeyValue(
                    "${windowedKey.key()}@$start",
                    value.copy(windowStart = start.toString(), windowEnd = end.toString()),
                )
            }
            .to(Config.perMinuteTopic, Produced.with(Serdes.String(), LabSerdes.json<WindowedRevenue>()))
    }

    /** A window whose length the data decides: it ends when the country stops ordering. */
    private fun sessions(items: KStream<String, EnrichedItem>) {
        items
            .groupBy(
                { _, item -> item.country.ifBlank { "unknown" } },
                Grouped.with(Serdes.String(), LabSerdes.json<EnrichedItem>()),
            )
            .windowedBy(SessionWindows.ofInactivityGapAndGrace(Duration.ofSeconds(30), grace))
            .count()
            .toStream()
            .map { windowedKey, count ->
                val start = Instant.ofEpochMilli(windowedKey.window().start())
                val end = Instant.ofEpochMilli(windowedKey.window().end())
                KeyValue("${windowedKey.key()}@$start", "$count items between $start and $end")
            }
            .to(Config.sessionsTopic, Produced.with(Serdes.String(), Serdes.String()))
    }

    /** Two moving streams, matched by proximity in event time rather than by bucket. */
    private fun windowedJoin(builder: StreamsBuilder, items: KStream<String, EnrichedItem>) {
        val byOrder = items
            .selectKey { _, item -> item.orderId }
            .repartition(
                Repartitioned.with(Serdes.String(), LabSerdes.json<EnrichedItem>())
                    .withName("by-order"),
            )

        val payments: KStream<String, Payment> = builder.stream(
            Config.paymentsTopic,
            Consumed.with(Serdes.String(), LabSerdes.json<Payment>())
                .withTimestampExtractor(OrderTimestampExtractor()),
        )

        byOrder
            .join(
                payments,
                { item, payment ->
                    SettledOrder(
                        orderId = item.orderId,
                        itemAmount = item.amount,
                        paidAmount = payment.amount,
                        method = payment.method,
                        covers = payment.amount + 0.01 >= item.amount,
                    )
                },
                JoinWindows.ofTimeDifferenceAndGrace(Duration.ofMinutes(5), grace),
                StreamJoined.with(Serdes.String(), LabSerdes.json<EnrichedItem>(), LabSerdes.json<Payment>()),
            )
            .peek { orderId, settled ->
                println("settled $orderId item=${"%.2f".format(settled.itemAmount)} paid=${"%.2f".format(settled.paidAmount)} covers=${settled.covers}")
            }
            .to(Config.settledTopic, Produced.with(Serdes.String(), LabSerdes.json<SettledOrder>()))
    }

    override fun onStart(streams: KafkaStreams) {
        QueryServer(streams, Config.queryPort).start()
    }
}
