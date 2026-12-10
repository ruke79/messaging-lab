/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package streamslab

import java.nio.file.Files
import kotlin.test.assertEquals
import kotlin.test.assertNull
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.TopologyTestDriver
import org.apache.kafka.streams.state.KeyValueStore
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

/**
 * Chapter 12, applied to a stateful topology. The driver exposes the state stores
 * directly, so an aggregation can be asserted on without going through an output topic
 * -- which is the same thing an interactive query does at runtime.
 */
class StatefulLabTest {

    private lateinit var driver: TopologyTestDriver

    @BeforeEach
    fun setUp() {
        val lab = StatefulLab()
        val props = Config.properties(lab.name)
        lab.configure(props)
        props["state.dir"] = Files.createTempDirectory("streams-lab-test").toString()
        driver = TopologyTestDriver(lab.topology(), props)
    }

    @AfterEach
    fun tearDown() {
        driver.close()
    }

    private fun item(orderId: String, productId: String, amount: Double, quantity: Int = 1) =
        EnrichedItem(
            orderId = orderId,
            productId = productId,
            quantity = quantity,
            unitPrice = amount / quantity,
            amount = amount,
            currency = "USD",
            country = "United States",
            state = "CA",
            city = "Mountain View",
            trackingId = "track-$orderId",
            highValue = amount >= Config.highValueThreshold,
        )

    @Test
    fun `revenue accumulates per product across orders`() {
        driver.createInputTopic(
            Config.productsTopic,
            Serdes.String().serializer(),
            LabSerdes.json<Product>().serializer(),
        ).pipeInput("OLJCESPC7Z", Product("OLJCESPC7Z", "Explorascope", "telescopes"))

        driver.createInputTopic(
            Config.currencyTopic,
            Serdes.String().serializer(),
            LabSerdes.json<CurrencyRate>().serializer(),
        ).pipeInput("USD", CurrencyRate("USD", 1.0))

        val items = driver.createInputTopic(
            Config.enrichedTopic,
            Serdes.String().serializer(),
            LabSerdes.json<EnrichedItem>().serializer(),
        )
        items.pipeInput("OLJCESPC7Z", item("order-1", "OLJCESPC7Z", 100.0))
        items.pipeInput("OLJCESPC7Z", item("order-2", "OLJCESPC7Z", 50.0, quantity = 2))

        val store: KeyValueStore<String, ProductRevenue> = driver.getKeyValueStore(StatefulLab.REVENUE_STORE)
        val total = store.get("OLJCESPC7Z")

        assertEquals(2, total.orders)
        assertEquals(3, total.units)
        assertEquals(150.0, total.revenue)
        assertEquals("Explorascope", total.productName)
    }

    @Test
    fun `an item whose product is not in the catalog is dropped by the inner join`() {
        driver.createInputTopic(
            Config.currencyTopic,
            Serdes.String().serializer(),
            LabSerdes.json<CurrencyRate>().serializer(),
        ).pipeInput("USD", CurrencyRate("USD", 1.0))

        driver.createInputTopic(
            Config.enrichedTopic,
            Serdes.String().serializer(),
            LabSerdes.json<EnrichedItem>().serializer(),
        ).pipeInput("NOSUCHPROD", item("order-3", "NOSUCHPROD", 42.0))

        val store: KeyValueStore<String, ProductRevenue> = driver.getKeyValueStore(StatefulLab.REVENUE_STORE)
        // Nothing failed and nothing was logged: the record is simply gone. This is the
        // failure mode that makes leftJoin the safer default when the table can lag.
        assertNull(store.get("NOSUCHPROD"))
    }

    @Test
    fun `a currency with no rate is dropped by the global table join`() {
        driver.createInputTopic(
            Config.productsTopic,
            Serdes.String().serializer(),
            LabSerdes.json<Product>().serializer(),
        ).pipeInput("HQTGWGPNH4", Product("HQTGWGPNH4", "The Comet Book", "books"))

        driver.createInputTopic(
            Config.enrichedTopic,
            Serdes.String().serializer(),
            LabSerdes.json<EnrichedItem>().serializer(),
        ).pipeInput("HQTGWGPNH4", item("order-4", "HQTGWGPNH4", 10.0).copy(currency = "XYZ"))

        val store: KeyValueStore<String, ProductRevenue> = driver.getKeyValueStore(StatefulLab.REVENUE_STORE)
        assertNull(store.get("HQTGWGPNH4"))
    }
}
