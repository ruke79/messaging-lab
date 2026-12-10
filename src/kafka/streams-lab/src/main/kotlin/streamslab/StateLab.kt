/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package streamslab

import java.util.Properties
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.common.utils.Bytes
import org.apache.kafka.streams.KafkaStreams
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.StreamsConfig
import org.apache.kafka.streams.Topology
import org.apache.kafka.streams.kstream.Consumed
import org.apache.kafka.streams.kstream.Grouped
import org.apache.kafka.streams.kstream.KStream
import org.apache.kafka.streams.kstream.Materialized
import org.apache.kafka.streams.processor.StateRestoreListener
import org.apache.kafka.streams.state.KeyValueStore
import org.slf4j.LoggerFactory

/**
 * Chapter 6. The topology is deliberately dull; the exercise is the configuration
 * around it and what the log says while it starts, restores and rebalances.
 */
class StateLab : Lab {
    override val name = "state"

    companion object {
        const val COUNTRY_STORE = "revenue-by-country"
        private val log = LoggerFactory.getLogger(StateLab::class.java)
    }

    private val standbys = Config.env("STREAMS_LAB_STANDBYS", "1").toInt()
    private val instanceId = Config.env("STREAMS_LAB_INSTANCE_ID", "")
    private val cacheBytes = Config.env("STREAMS_LAB_CACHE_BYTES", "10485760").toLong()
    private val commitInterval = Config.env("STREAMS_LAB_COMMIT_MS", "30000").toLong()

    override val intent = """
        State is the expensive part of a Kafka Streams application, and a rebalance is
        what makes you pay for it. This lab turns on the four defences the book
        describes and then lets you watch them work.

        * Changelog topics. The store below is backed by
          streams-lab-state-$COUNTRY_STORE-changelog, created with the topic configs
          passed to withLoggingEnabled. Delete the state directory and restart: the
          restore listener prints how many records had to be replayed to rebuild what
          was on local disk.
        * Standby replicas (num.standby.replicas=$standbys). A second instance keeps a warm
          copy, so a failure moves the task without replaying the changelog. Standbys
          only do anything if you run more than one instance.
        * Static membership (group.instance.id=${instanceId.ifBlank { "<unset>" }}). With it set,
          restarting an instance does not trigger a rebalance as long as it comes back
          inside session.timeout.ms. With it unset, every restart is a new member and
          the group rebalances twice.
        * Record caches (statestore.cache.max.bytes=$cacheBytes,
          commit.interval.ms=$commitInterval). The cache deduplicates updates to the same key
          before they reach the changelog and the downstream. Set it to 0 to see every
          intermediate update instead of only the last one per commit -- the same
          aggregation, many times the output.

        Tombstones: a null value in the compacted products topic deletes that key from
        the table. `streams-lab.sh seed --tombstone <product id>` writes one, and the
        line it prints below is the delete arriving.
    """

    override fun configure(props: Properties) {
        props[StreamsConfig.NUM_STANDBY_REPLICAS_CONFIG] = standbys
        props[StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG] = cacheBytes
        props[StreamsConfig.COMMIT_INTERVAL_MS_CONFIG] = commitInterval

        if (instanceId.isNotBlank()) {
            props[StreamsConfig.consumerPrefix(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG)] = instanceId
            // Static membership is only useful with a session timeout long enough to
            // cover a restart; otherwise the coordinator declares the member dead before
            // it returns and rebalances anyway.
            props[StreamsConfig.consumerPrefix(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG)] =
                Config.env("STREAMS_LAB_SESSION_TIMEOUT_MS", "60000").toInt()
        }
    }

    override fun topology(): Topology {
        val builder = StreamsBuilder()

        // A compacted topic read as a table is the clearest place to see a tombstone:
        // the null does not appear as a value, it removes the row.
        builder
            .table(
                Config.productsTopic,
                Consumed.with(Serdes.String(), LabSerdes.json<Product>()),
                Materialized.`as`("catalog"),
            )
            .toStream()
            .foreach { productId, product ->
                if (product == null) {
                    println("tombstone: $productId removed from the catalog")
                } else {
                    println("catalog: $productId -> ${product.name}")
                }
            }

        val items: KStream<String, EnrichedItem> = builder.stream(
            Config.enrichedTopic,
            Consumed.with(Serdes.String(), LabSerdes.json<EnrichedItem>()),
        )

        val changelogConfig = mapOf(
            "min.insync.replicas" to "1",
            // Small segments so that compaction actually runs during a lab session
            // rather than in an hour's time.
            "segment.bytes" to "1048576",
        )

        items
            .groupBy(
                { _, item -> item.country.ifBlank { "unknown" } },
                Grouped.with(Serdes.String(), LabSerdes.json<EnrichedItem>()),
            )
            .aggregate(
                { ProductRevenue("", 0, 0, 0.0) },
                { country, item, total ->
                    total.copy(
                        productId = country,
                        orders = total.orders + 1,
                        units = total.units + item.quantity,
                        revenue = total.revenue + item.amount,
                    )
                },
                Materialized.`as`<String, ProductRevenue, KeyValueStore<Bytes, ByteArray>>(COUNTRY_STORE)
                    .withKeySerde(Serdes.String())
                    .withValueSerde(LabSerdes.json<ProductRevenue>())
                    .withLoggingEnabled(changelogConfig),
            )
            .toStream()
            .foreach { country, total -> println("$country -> ${"%.2f".format(total.revenue)}") }

        return builder.build()
    }

    override fun onStart(streams: KafkaStreams) {
        streams.setGlobalStateRestoreListener(object : StateRestoreListener {
            override fun onRestoreStart(
                partition: org.apache.kafka.common.TopicPartition,
                store: String,
                start: Long,
                end: Long,
            ) {
                log.info("restore start {} {} records {}..{}", store, end - start, start, end)
            }

            override fun onBatchRestored(
                partition: org.apache.kafka.common.TopicPartition,
                store: String,
                batchEnd: Long,
                restored: Long,
            ) {
                log.info("restore batch {} {} records", store, restored)
            }

            override fun onRestoreEnd(
                partition: org.apache.kafka.common.TopicPartition,
                store: String,
                total: Long,
            ) {
                log.info("restore end {} {} records total", store, total)
            }
        })

        QueryServer(streams, Config.queryPort).start()
    }
}
