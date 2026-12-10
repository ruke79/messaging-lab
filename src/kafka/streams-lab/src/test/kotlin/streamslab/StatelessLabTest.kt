/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package streamslab

import java.nio.file.Files
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import oteldemo.Demo.Address
import oteldemo.Demo.CartItem
import oteldemo.Demo.Money
import oteldemo.Demo.OrderItem
import oteldemo.Demo.OrderResult
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.TopologyTestDriver
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

/**
 * Chapter 12. TopologyTestDriver runs the real topology against a simulated runtime:
 * no broker, no network, no waiting. A test that needs a Kafka cluster is an
 * integration test; this is not one, and it finishes in milliseconds.
 */
class StatelessLabTest {

    private lateinit var driver: TopologyTestDriver

    private fun order(orderId: String, productId: String, quantity: Int, unitPrice: Long) =
        OrderResult.newBuilder()
            .setOrderId(orderId)
            .setShippingTrackingId("track-$orderId")
            .setShippingCost(Money.newBuilder().setCurrencyCode("USD").setUnits(10))
            .setShippingAddress(
                Address.newBuilder()
                    .setCountry("United States")
                    .setState("CA")
                    .setCity("Mountain View"),
            )
            .addItems(
                OrderItem.newBuilder()
                    .setItem(CartItem.newBuilder().setProductId(productId).setQuantity(quantity))
                    .setCost(Money.newBuilder().setCurrencyCode("USD").setUnits(unitPrice)),
            )
            .build()

    @BeforeEach
    fun setUp() {
        val lab = StatelessLab()
        val props = Config.properties(lab.name)
        lab.configure(props)
        props["state.dir"] = Files.createTempDirectory("streams-lab-test").toString()
        driver = TopologyTestDriver(lab.topology(), props)
    }

    @AfterEach
    fun tearDown() {
        driver.close()
    }

    @Test
    fun `one order with two items becomes two enriched records`() {
        val input = driver.createInputTopic(
            Config.ordersTopic,
            Serdes.String().serializer(),
            LabSerdes.orderResult().serializer(),
        )
        val enriched = driver.createOutputTopic(
            Config.enrichedTopic,
            Serdes.String().deserializer(),
            LabSerdes.json<EnrichedItem>().deserializer(),
        )

        val twoItems = order("order-1", "OLJCESPC7Z", 2, 10)
            .toBuilder()
            .addItems(
                OrderItem.newBuilder()
                    .setItem(CartItem.newBuilder().setProductId("HQTGWGPNH4").setQuantity(1))
                    .setCost(Money.newBuilder().setCurrencyCode("USD").setUnits(25)),
            )
            .build()

        input.pipeInput("order-1", twoItems)

        val records = enriched.readKeyValuesToList()
        assertEquals(2, records.size)
        // flatMap rekeys by product id: the output key is no longer the order id.
        assertEquals(setOf("OLJCESPC7Z", "HQTGWGPNH4"), records.map { it.key }.toSet())
        assertEquals(20.0, records.first { it.key == "OLJCESPC7Z" }.value.amount)
    }

    @Test
    fun `an expensive line item is branched to the alerts topic as well`() {
        val input = driver.createInputTopic(
            Config.ordersTopic,
            Serdes.String().serializer(),
            LabSerdes.orderResult().serializer(),
        )
        val alerts = driver.createOutputTopic(
            Config.alertsTopic,
            Serdes.String().deserializer(),
            LabSerdes.json<EnrichedItem>().deserializer(),
        )
        val enriched = driver.createOutputTopic(
            Config.enrichedTopic,
            Serdes.String().deserializer(),
            LabSerdes.json<EnrichedItem>().deserializer(),
        )

        input.pipeInput("order-2", order("order-2", "66VCHSJNUP", 2, 400))
        input.pipeInput("order-3", order("order-3", "L9ECAV7KIM", 1, 5))

        val alerted = alerts.readKeyValuesToList()
        assertEquals(1, alerted.size)
        assertEquals("66VCHSJNUP", alerted.single().key)
        assertTrue(alerted.single().value.highValue)

        // merge puts both branches back together, so the enriched topic has both.
        assertEquals(2, enriched.readKeyValuesToList().size)
    }

    @Test
    fun `an order with no items is filtered out`() {
        val input = driver.createInputTopic(
            Config.ordersTopic,
            Serdes.String().serializer(),
            LabSerdes.orderResult().serializer(),
        )
        val enriched = driver.createOutputTopic(
            Config.enrichedTopic,
            Serdes.String().deserializer(),
            LabSerdes.json<EnrichedItem>().deserializer(),
        )

        input.pipeInput("order-4", OrderResult.newBuilder().setOrderId("order-4").build())

        assertTrue(enriched.isEmpty)
    }
}
