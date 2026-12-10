/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package streamslab

import java.util.Properties
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.KeyValue
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.StreamsConfig
import org.apache.kafka.streams.Topology
import org.apache.kafka.streams.errors.LogAndContinueExceptionHandler
import org.apache.kafka.streams.kstream.Branched
import org.apache.kafka.streams.kstream.Consumed
import org.apache.kafka.streams.kstream.KStream
import org.apache.kafka.streams.kstream.Named
import org.apache.kafka.streams.kstream.Produced
import org.apache.kafka.streams.kstream.Repartitioned

/**
 * Chapter 3. Every operator here processes one record with no memory of any other, which
 * is what makes them stateless: no state store, no changelog, nothing to restore.
 */
class StatelessLab : Lab {
    override val name = "stateless"

    override val intent = """
        Turns one order into one record per line item, and routes the expensive ones
        aside. Six operators do the work: peek, filterNot, flatMap, repartition, split
        and merge.

        Three things to look for:

        * flatMap changes the key, so the stream is marked for repartitioning. The
          explicit repartition() call is what turns that mark into a real topic --
          visible in the description below as a sink and a source with the same name.
          Writing straight to an output topic instead would not have repartitioned
          anything, because nothing downstream needed the new key to be correct.
        * split/branch is not a filter run twice. A record leaves through the first
          predicate that matches, and the default branch collects the rest.
        * A deserialization failure on the source topic is survivable but only because
          this lab sets the handler to LogAndContinue. The default is LogAndFail, which
          takes the whole application down on one bad record. Produce a poison record
          with `streams-lab.sh seed --poison` and watch the log rather than the crash.
    """

    override fun configure(props: Properties) {
        // The demo's orders topic is protobuf with no schema registry, so a record that
        // is not an OrderResult is indistinguishable from a corrupted one. Skipping it
        // is a choice, not a default.
        props[StreamsConfig.DESERIALIZATION_EXCEPTION_HANDLER_CLASS_CONFIG] =
            LogAndContinueExceptionHandler::class.java.name
    }

    override fun topology(): Topology {
        val builder = StreamsBuilder()

        val orders = builder.stream(
            Config.ordersTopic,
            Consumed.with(Serdes.String(), LabSerdes.orderResult()),
        )

        val items: KStream<String, EnrichedItem> = orders
            .peek { key, order -> println("order $key: ${order.itemsCount} items") }
            .filterNot { _, order -> order.itemsList.isEmpty() }
            .flatMap { _, order ->
                val address = order.shippingAddress
                order.itemsList.map { item ->
                    val unitPrice = item.cost.toAmount()
                    val amount = unitPrice * item.item.quantity
                    KeyValue(
                        item.item.productId,
                        EnrichedItem(
                            orderId = order.orderId,
                            productId = item.item.productId,
                            quantity = item.item.quantity,
                            unitPrice = unitPrice,
                            amount = amount,
                            currency = item.cost.currencyCode,
                            country = address.country,
                            state = address.state,
                            city = address.city,
                            trackingId = order.shippingTrackingId,
                            highValue = amount >= Config.highValueThreshold,
                        ),
                    )
                }
            }
            // The key changed from order id to product id. Everything downstream that
            // cares about per-product grouping needs the records to actually be on the
            // right partition, which costs a round trip through Kafka.
            .repartition(
                Repartitioned.with(Serdes.String(), LabSerdes.json<EnrichedItem>())
                    .withName("by-product"),
            )

        val branches = items
            .split(Named.`as`("value-"))
            .branch({ _, item -> item.highValue }, Branched.`as`("high"))
            .defaultBranch(Branched.`as`("normal"))

        val high = branches["value-high"]!!
        val normal = branches["value-normal"]!!

        val produced = Produced.with(Serdes.String(), LabSerdes.json<EnrichedItem>())

        high
            .peek { _, item -> println("alert: ${item.productId} at ${item.amount} ${item.currency}") }
            .to(Config.alertsTopic, produced)

        // Merging puts the two substreams back together in no particular order. It is
        // the inverse of split, and the only way to have both a side effect per branch
        // and one output topic.
        high.merge(normal).to(Config.enrichedTopic, produced)

        return builder.build()
    }
}
