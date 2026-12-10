/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package streamslab

import java.time.Duration
import java.util.Properties
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.apache.kafka.common.serialization.StringDeserializer
import org.apache.kafka.common.serialization.StringSerializer
import oteldemo.Demo.Address
import oteldemo.Demo.CartItem
import oteldemo.Demo.Money
import oteldemo.Demo.OrderItem
import oteldemo.Demo.OrderResult

/**
 * Writes the reference data the labs join against, and the awkward records they are
 * meant to survive.
 *
 * The demo produces orders and nothing else, so the catalog, the currency rates and the
 * payments have to come from somewhere. Keeping them here rather than in a fixture file
 * means the joins are exercised against the same product ids the demo actually sells.
 */
object Seeder {

    // Straight from src/postgresql/init.sql, so that every product id the demo can sell
    // has a catalog row and the inner join never silently drops an order.
    private val catalog = listOf(
        Product("OLJCESPC7Z", "National Park Foundation Explorascope", "telescopes"),
        Product("66VCHSJNUP", "Starsense Explorer Refractor Telescope", "telescopes"),
        Product("1YMWWN1N4O", "Eclipsmart Travel Refractor Telescope", "telescopes"),
        Product("L9ECAV7KIM", "Lens Cleaning Kit", "accessories"),
        Product("2ZYFJ3GM2N", "Roof Binoculars", "binoculars"),
        Product("0PUK6V6EV0", "Solar System Color Imager", "accessories"),
        Product("LS4PSXUNUM", "Red Flashlight", "accessories"),
        Product("9SIQT8TOJO", "Optical Tube Assembly", "accessories"),
        Product("6E92ZMYYFZ", "Solar Filter", "accessories"),
        Product("HQTGWGPNH4", "The Comet Book", "books"),
    )

    // src/currency/src/server.cpp keeps its table in euros; the labs convert to USD, so
    // each rate below is dollars per unit of that currency.
    private val euroRates = mapOf(
        "EUR" to 1.0, "USD" to 1.1305, "JPY" to 126.40, "BGN" to 1.9558, "CZK" to 25.592,
        "DKK" to 7.4609, "GBP" to 0.85970, "HUF" to 315.51, "PLN" to 4.2996, "RON" to 4.7463,
        "SEK" to 10.5375, "CHF" to 1.1360, "ISK" to 136.80, "NOK" to 9.8040, "HRK" to 7.4210,
        "RUB" to 74.4208, "TRY" to 6.1247, "AUD" to 1.6072, "BRL" to 4.2682, "CAD" to 1.5128,
        "CNY" to 7.5857, "HKD" to 8.8743, "IDR" to 15999.40, "ILS" to 4.0875, "INR" to 79.4320,
        "KRW" to 1275.05, "MXN" to 21.7999, "MYR" to 4.6289, "NZD" to 1.6679, "PHP" to 59.083,
        "SGD" to 1.5349, "THB" to 36.012, "ZAR" to 16.0583,
    )

    fun run(args: List<String>) {
        when (args.firstOrNull() ?: "catalog") {
            "catalog" -> catalog()
            "orders" -> orders(args.getOrNull(1)?.toIntOrNull() ?: 50)
            "payments" -> payments()
            "poison" -> poison()
            "tombstone" -> tombstone(args.getOrNull(1) ?: catalog.first().productId)
            else -> {
                System.err.println(
                    "usage: seed [catalog|orders <count>|payments|poison|tombstone <product id>]",
                )
                kotlin.system.exitProcess(2)
            }
        }
    }

    private fun producer(): KafkaProducer<String, ByteArray> {
        val props = Properties()
        props[ProducerConfig.BOOTSTRAP_SERVERS_CONFIG] = Config.bootstrapServers
        props[ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java.name
        props[ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG] = ByteArraySerializer::class.java.name
        props[ProducerConfig.ACKS_CONFIG] = "all"
        Config.applySasl(props)
        return KafkaProducer(props)
    }

    private fun catalog() {
        // A day ago, not now. Kafka Streams processes the record with the lowest
        // timestamp first, so a catalog stamped later than the orders it is joined
        // against is applied to the table only after every stream record has already
        // been processed -- and an inner join against an empty table drops all of them.
        // A catalog that predates the orders is also simply true.
        val asOf = System.currentTimeMillis() - 24 * 60 * 60 * 1000L

        producer().use { producer ->
            catalog.forEach { product ->
                producer.send(
                    ProducerRecord(
                        Config.productsTopic,
                        null,
                        asOf,
                        product.productId,
                        LabSerdes.mapper.writeValueAsBytes(product),
                    ),
                ).get()
                println("catalog ${product.productId} ${product.name}")
            }
            euroRates.forEach { (code, euroRate) ->
                val rate = CurrencyRate(code, euroRates.getValue("USD") / euroRate)
                producer.send(
                    ProducerRecord(
                        Config.currencyTopic,
                        null,
                        asOf,
                        code,
                        LabSerdes.mapper.writeValueAsBytes(rate),
                    ),
                ).get()
            }
            println("${catalog.size} products, ${euroRates.size} currency rates")
        }
    }

    /**
     * Orders in the shape checkout produces them, for running the labs without the rest
     * of the demo.
     *
     * The demo's own checkout is the real source of this topic and should be preferred
     * when it is available. This exists because the labs are worth running against a
     * single broker on a laptop, and because a seeded run can spread timestamps over a
     * known range -- which the windowed exercises need and a live shop will not give you
     * on demand.
     */
    private fun orders(count: Int) {
        val random = kotlin.random.Random(seed = 42)
        val currencies = listOf("USD", "USD", "USD", "EUR", "GBP", "JPY")
        val places = listOf(
            Triple("United States", "CA", "Mountain View"),
            Triple("United States", "NY", "New York"),
            Triple("Germany", "BE", "Berlin"),
            Triple("Japan", "13", "Tokyo"),
        )
        // Prices are per unit and in the order's own currency, chosen so that a few
        // orders land above the high-value threshold and most do not.
        val prices = listOf(19L, 49L, 129L, 349L, 620L)

        val now = System.currentTimeMillis()
        producer().use { producer ->
            repeat(count) { index ->
                val place = places[random.nextInt(places.size)]
                val currency = currencies[random.nextInt(currencies.size)]
                val orderId = "seed-%04d".format(index)
                val builder = OrderResult.newBuilder()
                    .setOrderId(orderId)
                    .setShippingTrackingId("track-$orderId")
                    .setShippingCost(
                        Money.newBuilder().setCurrencyCode(currency).setUnits(10).setNanos(0),
                    )
                    .setShippingAddress(
                        Address.newBuilder()
                            .setCountry(place.first)
                            .setState(place.second)
                            .setCity(place.third),
                    )
                repeat(1 + random.nextInt(3)) {
                    val product = catalog[random.nextInt(catalog.size)]
                    builder.addItems(
                        OrderItem.newBuilder()
                            .setItem(
                                CartItem.newBuilder()
                                    .setProductId(product.productId)
                                    .setQuantity(1 + random.nextInt(3)),
                            )
                            .setCost(
                                Money.newBuilder()
                                    .setCurrencyCode(currency)
                                    .setUnits(prices[random.nextInt(prices.size)])
                                    .setNanos(990_000_000),
                            ),
                    )
                }
                // Spread backwards from now at five seconds an order, so a run of 50
                // covers about four minutes and a one-minute tumbling window has
                // several complete buckets to close.
                val timestamp = now - (count - index) * 5_000L
                producer.send(
                    ProducerRecord(
                        Config.ordersTopic,
                        null,
                        timestamp,
                        orderId,
                        builder.build().toByteArray(),
                    ),
                )
            }
        }
        println("wrote $count orders to ${Config.ordersTopic}")
    }

    /**
     * One payment per order seen on the enriched topic, stamped with the order's own
     * timestamp so the windowed join has something to match in event time rather than
     * in whatever order the seeder happened to run.
     */
    private fun payments() {
        val consumerProps = Properties()
        consumerProps[ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG] = Config.bootstrapServers
        consumerProps[ConsumerConfig.GROUP_ID_CONFIG] = "streams-lab-seeder"
        consumerProps[ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG] = StringDeserializer::class.java.name
        consumerProps[ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG] = ByteArrayDeserializer::class.java.name
        consumerProps[ConsumerConfig.AUTO_OFFSET_RESET_CONFIG] = "earliest"
        consumerProps[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG] = "false"

        // An order is paid once, for the whole basket, so the totals have to be summed
        // across line items before anything is written. The timestamp kept is the
        // earliest line item's, which is as close to when the order happened as this
        // topic can say.
        data class Total(var amount: Double, var currency: String, var timestamp: Long)

        val totals = linkedMapOf<String, Total>()

        KafkaConsumer<String, ByteArray>(consumerProps).use { consumer ->
            consumer.subscribe(listOf(Config.enrichedTopic))
            var idle = 0
            while (idle < 3) {
                val records = consumer.poll(Duration.ofSeconds(2))
                if (records.isEmpty) {
                    idle += 1
                    continue
                }
                idle = 0
                records.forEach { record ->
                    val item: EnrichedItem = readJson(record.value())
                    val total = totals.getOrPut(item.orderId) {
                        Total(0.0, item.currency, record.timestamp())
                    }
                    total.amount += item.amount
                    total.timestamp = minOf(total.timestamp, record.timestamp())
                }
            }
        }

        producer().use { producer ->
            totals.entries.forEachIndexed { index, (orderId, total) ->
                // Every fifth payment is deliberately short of the basket, so that the
                // join has something to disagree about.
                val short = index % 5 == 4
                val payment = Payment(
                    orderId = orderId,
                    amount = if (short) total.amount / 2 else total.amount,
                    currency = total.currency,
                    method = if (short) "gift-card" else "card",
                )
                producer.send(
                    ProducerRecord(
                        Config.paymentsTopic,
                        null,
                        total.timestamp,
                        orderId,
                        LabSerdes.mapper.writeValueAsBytes(payment),
                    ),
                )
            }
        }
        println("${totals.size} payments for ${totals.size} orders")
    }

    /** Not an OrderResult. The stateless lab survives it; the default handler would not. */
    private fun poison() {
        producer().use { producer ->
            producer.send(
                ProducerRecord(
                    Config.ordersTopic,
                    "poison",
                    "this is not a protobuf OrderResult".toByteArray(),
                ),
            ).get()
        }
        println("wrote one unparseable record to ${Config.ordersTopic}")
    }

    /** A null value against a compacted topic is a delete, not an empty row. */
    private fun tombstone(productId: String) {
        producer().use { producer ->
            producer.send(ProducerRecord(Config.productsTopic, productId, null)).get()
        }
        println("wrote a tombstone for $productId to ${Config.productsTopic}")
    }
}
