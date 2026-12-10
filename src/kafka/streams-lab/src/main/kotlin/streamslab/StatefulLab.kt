/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package streamslab

import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.KafkaStreams
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.Topology
import org.apache.kafka.streams.kstream.Consumed
import org.apache.kafka.streams.kstream.GlobalKTable
import org.apache.kafka.streams.kstream.Grouped
import org.apache.kafka.streams.kstream.KStream
import org.apache.kafka.streams.kstream.KTable
import org.apache.kafka.streams.kstream.Materialized
import org.apache.kafka.streams.kstream.Produced
import org.apache.kafka.streams.state.KeyValueStore

/**
 * Chapter 4. Two joins and one aggregation, which between them need three of the four
 * abstractions in the DSL: KStream, KTable and GlobalKTable.
 */
class StatefulLab : Lab {
    override val name = "stateful"

    companion object {
        const val REVENUE_STORE = "revenue-by-product"
    }

    override val intent = """
        Enriches each line item with the product catalog and a currency rate, then keeps
        a running total per product.

        The three abstractions, and why each one is the one it is:

        * orders.enriched is a KStream. Each line item is a fact: it happened, and a
          later item does not replace an earlier one.
        * products is a KTable. Only the latest row per product id matters, so it is a
          changelog, and it is partitioned -- each task holds only its share.
        * currency-rates is a GlobalKTable. It is small, and every task needs every row
          to convert any currency, so it is replicated in full to every instance.

        Co-partitioning is required for the KTable join and not for the GlobalKTable
        one. orders.enriched and products must therefore have the same partition count;
        if they do not, this application fails at startup rather than joining wrongly.
        That failure is worth causing on purpose once -- see the lab guide.

        The running total is materialized under "$REVENUE_STORE" and served over HTTP on
        port ${Config.queryPort}: an interactive query, which is the feature that makes a
        Kafka Streams application a queryable microservice rather than only a pipeline.
    """

    override fun topology(): Topology {
        val builder = StreamsBuilder()

        val items: KStream<String, EnrichedItem> = builder.stream(
            Config.enrichedTopic,
            Consumed.with(Serdes.String(), LabSerdes.json<EnrichedItem>()),
        )

        val products: KTable<String, Product> = builder.table(
            Config.productsTopic,
            Consumed.with(Serdes.String(), LabSerdes.json<Product>()),
            Materialized.`as`("products-store"),
        )

        val rates: GlobalKTable<String, CurrencyRate> = builder.globalTable(
            Config.currencyTopic,
            Consumed.with(Serdes.String(), LabSerdes.json<CurrencyRate>()),
            Materialized.`as`("currency-store"),
        )

        val joined: KStream<String, JoinedItem> = items
            // An inner join: a line item for a product that is not in the catalog is
            // dropped. leftJoin would keep it with a null right side instead, which is
            // the right choice when the catalog is allowed to lag behind orders.
            .join(products) { item, product ->
                JoinedItem(item, product.name, product.category, item.amount)
            }
            // The GlobalKTable is keyed by currency code, not by the stream's key, so
            // the join takes a mapper that says which row to look up.
            .join(
                rates,
                { _, joinedItem -> joinedItem.item.currency },
                { joinedItem, rate ->
                    joinedItem.copy(usdAmount = joinedItem.item.amount * rate.usdRate)
                },
            )

        val revenue: KTable<String, ProductRevenue> = joined
            .groupByKey(Grouped.with(Serdes.String(), LabSerdes.json<JoinedItem>()))
            .aggregate(
                { ProductRevenue("", 0, 0, 0.0) },
                { productId, joinedItem, total ->
                    ProductRevenue(
                        productId = productId,
                        orders = total.orders + 1,
                        units = total.units + joinedItem.item.quantity,
                        revenue = total.revenue + joinedItem.usdAmount,
                        productName = joinedItem.productName,
                        category = joinedItem.category,
                    )
                },
                Materialized.`as`<String, ProductRevenue, KeyValueStore<org.apache.kafka.common.utils.Bytes, ByteArray>>(REVENUE_STORE)
                    .withKeySerde(Serdes.String())
                    .withValueSerde(LabSerdes.json<ProductRevenue>()),
            )

        revenue
            .toStream()
            .peek { productId, total -> println("$productId -> ${"%.2f".format(total.revenue)} USD over ${total.orders} items") }
            .to(Config.revenueTopic, Produced.with(Serdes.String(), LabSerdes.json<ProductRevenue>()))

        return builder.build()
    }

    override fun onStart(streams: KafkaStreams) {
        QueryServer(streams, Config.queryPort).start()
    }
}
