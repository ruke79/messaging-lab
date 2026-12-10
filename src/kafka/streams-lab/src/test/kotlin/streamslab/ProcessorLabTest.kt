/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package streamslab

import java.nio.file.Files
import java.time.Duration
import java.time.Instant
import kotlin.test.assertEquals
import kotlin.test.assertTrue
import org.apache.kafka.common.serialization.Serdes
import org.apache.kafka.streams.TopologyTestDriver
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

/**
 * Chapter 12 again, on the one thing that is genuinely hard to test any other way: a
 * function that fires on a schedule. The driver advances both clocks on demand, so a
 * punctuator that would take half a minute in production fires immediately here.
 *
 * One behaviour these tests had to be written around, because it is real and not a
 * quirk of the driver: a STREAM_TIME punctuator scheduled in init() is scheduled
 * relative to the stream time at that moment, which is the epoch before any record has
 * been seen. The first record therefore carries stream time past the first deadline and
 * punctuates immediately. On a topic whose timestamps are anywhere near now, the first
 * stream-time punctuation always lands on the first record.
 */
class ProcessorLabTest {

    private lateinit var driver: TopologyTestDriver

    private val start: Instant = Instant.parse("2026-01-01T00:00:00Z")

    @BeforeEach
    fun setUp() {
        val lab = ProcessorLab()
        val props = Config.properties(lab.name)
        lab.configure(props)
        props["state.dir"] = Files.createTempDirectory("streams-lab-test").toString()
        driver = TopologyTestDriver(lab.topology(), props, start)
    }

    @AfterEach
    fun tearDown() {
        driver.close()
    }

    private fun item(productId: String, amount: Double) = EnrichedItem(
        orderId = "order-1",
        productId = productId,
        quantity = 1,
        unitPrice = amount,
        amount = amount,
        currency = "USD",
        country = "United States",
        state = "CA",
        city = "Mountain View",
        trackingId = "track",
        highValue = false,
    )

    private fun input() = driver.createInputTopic(
        Config.enrichedTopic,
        Serdes.String().serializer(),
        LabSerdes.json<EnrichedItem>().serializer(),
    )

    private fun stats() = driver.createOutputTopic(
        Config.statsTopic,
        Serdes.String().deserializer(),
        LabSerdes.json<Snapshot>().deserializer(),
    )

    @Test
    fun `the wall clock punctuator fires without any new records`() {
        val input = input()
        val stats = stats()

        input.pipeInput("OLJCESPC7Z", item("OLJCESPC7Z", 100.0), start)
        // Whatever stream time did on the way in is not what this test is about.
        stats.readKeyValuesToList()

        // No new records at all, only the system clock moving.
        driver.advanceWallClockTime(Duration.ofSeconds(20))

        val emitted = stats.readKeyValuesToList()
        assertEquals(1, emitted.size)
        assertEquals("wall-clock", emitted.single().key)
        assertEquals(1, emitted.single().value.products)
        assertEquals(100.0, emitted.single().value.revenue)
    }

    @Test
    fun `stream time only advances with records`() {
        val input = input()
        val stats = stats()

        input.pipeInput("OLJCESPC7Z", item("OLJCESPC7Z", 10.0), start)
        stats.readKeyValuesToList()

        // The wall clock moves; stream time does not, because nothing arrived.
        driver.advanceWallClockTime(Duration.ofSeconds(20))
        val duringIdle = stats.readKeyValuesToList()
        assertTrue(
            duringIdle.all { it.key == "wall-clock" },
            "an idle stream should only produce wall-clock snapshots, got ${duringIdle.map { it.key }}",
        )

        // A record with a later timestamp is the only thing that moves stream time past
        // the next deadline.
        input.pipeInput("HQTGWGPNH4", item("HQTGWGPNH4", 5.0), start.plusSeconds(45))

        val afterRecord = stats.readKeyValuesToList()
        val streamTime = afterRecord.filter { it.key == "stream-time" }
        assertTrue(streamTime.isNotEmpty(), "expected a stream-time snapshot after the clock moved")
        assertEquals(2, streamTime.last().value.products)
        assertEquals(15.0, streamTime.last().value.revenue)
    }
}
