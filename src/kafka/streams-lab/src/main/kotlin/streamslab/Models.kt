/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package streamslab

import com.fasterxml.jackson.annotation.JsonProperty

/**
 * One line item of one order, flattened out of the OrderResult protobuf.
 *
 * Every downstream exercise, in this project and in the ksqlDB lab next door, reads
 * this shape. The field names are snake_case because ksqlDB derives column names from
 * them directly.
 */
data class EnrichedItem(
    @get:JsonProperty("order_id") val orderId: String,
    @get:JsonProperty("product_id") val productId: String,
    @get:JsonProperty("quantity") val quantity: Int,
    @get:JsonProperty("unit_price") val unitPrice: Double,
    @get:JsonProperty("amount") val amount: Double,
    @get:JsonProperty("currency") val currency: String,
    @get:JsonProperty("country") val country: String,
    @get:JsonProperty("state") val state: String,
    @get:JsonProperty("city") val city: String,
    @get:JsonProperty("tracking_id") val trackingId: String,
    @get:JsonProperty("high_value") val highValue: Boolean,
)

/** A running total per product: the table side of the stream/table duality. */
data class ProductRevenue(
    @get:JsonProperty("product_id") val productId: String,
    @get:JsonProperty("orders") val orders: Long,
    @get:JsonProperty("units") val units: Long,
    @get:JsonProperty("revenue") val revenue: Double,
    @get:JsonProperty("product_name") val productName: String = "",
    @get:JsonProperty("category") val category: String = "",
)

/** The same total, but bounded by a window, so the key carries a time range too. */
data class WindowedRevenue(
    @get:JsonProperty("product_id") val productId: String,
    @get:JsonProperty("window_start") val windowStart: String,
    @get:JsonProperty("window_end") val windowEnd: String,
    @get:JsonProperty("orders") val orders: Long,
    @get:JsonProperty("revenue") val revenue: Double,
)

/** The product catalog, read as a table because only the latest row per key matters. */
data class Product(
    @get:JsonProperty("product_id") val productId: String,
    @get:JsonProperty("name") val name: String,
    @get:JsonProperty("category") val category: String,
)

/** A rate against USD, read as a global table because every task needs every row. */
data class CurrencyRate(
    @get:JsonProperty("code") val code: String,
    @get:JsonProperty("usd_rate") val usdRate: Double,
)

/** A line item after both joins: catalog on the left, currency on the right. */
data class JoinedItem(
    @get:JsonProperty("item") val item: EnrichedItem,
    @get:JsonProperty("product_name") val productName: String,
    @get:JsonProperty("category") val category: String,
    @get:JsonProperty("usd_amount") val usdAmount: Double,
)

/** Written by the seeder so that the windowed join has a second stream to join with. */
data class Payment(
    @get:JsonProperty("order_id") val orderId: String,
    @get:JsonProperty("amount") val amount: Double,
    @get:JsonProperty("currency") val currency: String,
    @get:JsonProperty("method") val method: String,
)

/**
 * A line item matched to its order's payment inside the join window.
 *
 * The payment is for the whole basket while the stream carries one record per line
 * item, so `covers` asks the only question the two can answer together: was the
 * payment at least as large as this line?
 */
data class SettledOrder(
    @get:JsonProperty("order_id") val orderId: String,
    @get:JsonProperty("item_amount") val itemAmount: Double,
    @get:JsonProperty("paid_amount") val paidAmount: Double,
    @get:JsonProperty("method") val method: String,
    @get:JsonProperty("covers") val covers: Boolean,
)

/** Emitted by the Processor API lab's punctuator, on a schedule rather than per record. */
data class Snapshot(
    @get:JsonProperty("emitted_by") val emittedBy: String,
    @get:JsonProperty("products") val products: Int,
    @get:JsonProperty("orders") val orders: Long,
    @get:JsonProperty("revenue") val revenue: Double,
)
