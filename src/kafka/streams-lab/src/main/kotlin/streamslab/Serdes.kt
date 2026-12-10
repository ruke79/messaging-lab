/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package streamslab

import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.fasterxml.jackson.module.kotlin.readValue
import oteldemo.Demo.OrderResult
import org.apache.kafka.common.serialization.Deserializer
import org.apache.kafka.common.serialization.Serde
import org.apache.kafka.common.serialization.Serializer

/**
 * The serdes the labs use.
 *
 * Chapter 3 spends most of its length here for a reason: a Kafka Streams topology is
 * only as correct as its serdes, and a serde failure is the most common way for one of
 * these applications to fall over in production. The demo's orders topic carries
 * protobuf with no schema registry, so the deserializer below is the whole contract.
 */
object LabSerdes {

    val mapper = jacksonObjectMapper()
        .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)

    fun orderResult(): Serde<OrderResult> = ProtobufSerde()

    inline fun <reified T : Any> json(): Serde<T> = JsonSerde(T::class.java)

    class ProtobufSerde : Serde<OrderResult> {
        override fun serializer(): Serializer<OrderResult> =
            Serializer { _, data -> data?.toByteArray() }

        override fun deserializer(): Deserializer<OrderResult> =
            Deserializer { _, bytes -> bytes?.let { OrderResult.parseFrom(it) } }
    }

    class JsonSerde<T : Any>(private val type: Class<T>) : Serde<T> {
        override fun serializer(): Serializer<T> =
            Serializer { _, data -> data?.let { mapper.writeValueAsBytes(it) } }

        override fun deserializer(): Deserializer<T> =
            Deserializer { _, bytes -> bytes?.let { mapper.readValue(it, type) } }
    }
}

/** units and nanos are how protobuf carries a decimal without a decimal type. */
fun oteldemo.Demo.Money.toAmount(): Double = units + nanos / 1_000_000_000.0

inline fun <reified T : Any> readJson(bytes: ByteArray): T = LabSerdes.mapper.readValue(bytes)
