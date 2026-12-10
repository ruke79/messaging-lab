/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package streamslab

import oteldemo.Demo.OrderResult
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.streams.StreamsBuilder
import org.apache.kafka.streams.Topology
import org.apache.kafka.streams.kstream.Branched
import org.apache.kafka.streams.kstream.Consumed
import org.apache.kafka.streams.kstream.KStream
import org.apache.kafka.streams.kstream.Named
import org.apache.kafka.streams.kstream.Produced
import org.apache.kafka.streams.processor.api.Processor
import org.apache.kafka.streams.processor.api.ProcessorContext
import org.apache.kafka.streams.processor.api.Record

/**
 * Chapter 2. The same program written twice, once with the DSL and once with the
 * Processor API, so that the two abstraction levels can be compared side by side.
 *
 * Set STREAMS_LAB_API=processor to run the second version.
 */
class TopologyLab : Lab {
    private val api = Config.env("STREAMS_LAB_API", "dsl")

    // The two versions get separate application ids, and so separate consumer groups.
    // Sharing one would mean the second version resumes from the first's committed
    // offsets and prints nothing at all, which looks exactly like a broken topology.
    override val name = if (api == "processor") "topology-processor" else "topology-dsl"

    private val validTopic = Config.env("STREAMS_LAB_TOPIC_VALID", "orders.valid")
    private val invalidTopic = Config.env("STREAMS_LAB_TOPIC_INVALID", "orders.invalid")

    override val intent = """
        A topology is a directed graph of source, stream and sink processors, and the
        printed description below is that graph.

        Two things to look for:

        * Sub-topologies. This program reads three topics -- orders, and the two topics
          it just wrote -- so Kafka Streams splits it into three sub-topologies that
          exchange data only through Kafka, never in memory.
        * Tasks. One task is created per partition of the widest source topic, so the
          demo's three-partition orders topic caps this application at three tasks no
          matter how many threads it is given (STREAMS_LAB_THREADS).

        Running with STREAMS_LAB_API=processor builds the identical dataflow out of
        addSource/addProcessor calls instead, which is what the DSL compiles down to.
    """

    override fun topology(): Topology = if (api == "processor") processorApi() else dsl()

    private fun dsl(): Topology {
        val builder = StreamsBuilder()
        val consumed = Consumed.with(Serdes.String(), LabSerdes.orderResult())
        val produced = Produced.with(Serdes.String(), LabSerdes.orderResult())

        val orders: KStream<String, OrderResult> = builder.stream(Config.ordersTopic, consumed)

        orders.foreach { key, order ->
            println("(DSL) order $key with ${order.itemsCount} items")
        }

        // An order with no items is the closest thing this pipeline has to the book's
        // misspelled chatbot command: structurally fine, semantically useless.
        val branches = orders
            .split(Named.`as`("check-"))
            .branch({ _, order -> order.itemsCount > 0 }, Branched.`as`("valid"))
            .defaultBranch(Branched.`as`("invalid"))

        branches["check-valid"]!!.to(validTopic, produced)
        branches["check-invalid"]!!.to(invalidTopic, produced)

        // Reading the two topics back is what creates the extra sub-topologies. Nothing
        // is passed in memory here; the records make a round trip through the broker.
        builder.stream(validTopic, consumed)
            .foreach { key, _ -> println("(DSL) accepted $key") }
        builder.stream(invalidTopic, consumed)
            .foreach { key, _ -> println("(DSL) rejected $key") }

        return builder.build()
    }

    private fun processorApi(): Topology {
        val topology = Topology()

        topology.addSource(
            "OrderSource",
            StringDeserializer(),
            LabSerdes.orderResult().deserializer(),
            Config.ordersTopic,
        )
        topology.addProcessor("SayHello", { SayHelloProcessor() }, "OrderSource")

        return topology
    }

    private class SayHelloProcessor : Processor<String, OrderResult, Void, Void> {
        override fun init(context: ProcessorContext<Void, Void>) {}

        override fun process(record: Record<String, OrderResult>) {
            println("(Processor API) order ${record.key()} with ${record.value().itemsCount} items")
        }

        override fun close() {}
    }
}
