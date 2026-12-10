/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package streamslab

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import java.net.InetSocketAddress
import java.time.Instant
import org.apache.kafka.streams.KafkaStreams
import org.apache.kafka.streams.StoreQueryParameters
import org.apache.kafka.streams.errors.InvalidStateStoreException
import org.apache.kafka.streams.state.QueryableStoreTypes

/**
 * Interactive queries over HTTP.
 *
 * The state store already holds the answer; this only exposes it. The endpoints are
 * deliberately thin so that what is being demonstrated stays visible: a Kafka Streams
 * application can be read from directly, without a database in front of it.
 *
 *   GET /store/<name>          every entry in a key-value store
 *   GET /store/<name>/<key>    one entry
 *   GET /window/<name>/<key>   every window currently retained for one key
 *   GET /instances             which instance holds which store, for a real cluster
 */
class QueryServer(private val streams: KafkaStreams, private val port: Int) {

    fun start() {
        val server = HttpServer.create(InetSocketAddress(port), 0)
        server.createContext("/", ::handle)
        server.executor = null
        server.start()
        println("interactive queries on http://0.0.0.0:$port/")
    }

    private fun handle(exchange: HttpExchange) {
        val path = exchange.requestURI.path.trim('/').split('/').filter { it.isNotEmpty() }
        try {
            val body = when {
                path.isEmpty() -> mapOf(
                    "endpoints" to listOf(
                        "/store/<name>", "/store/<name>/<key>",
                        "/window/<name>/<key>", "/instances",
                    ),
                )
                path[0] == "instances" -> instances()
                path[0] == "store" && path.size == 2 -> allEntries(path[1])
                path[0] == "store" && path.size == 3 -> oneEntry(path[1], path[2])
                path[0] == "window" && path.size == 3 -> windows(path[1], path[2])
                else -> null
            }
            if (body == null) {
                respond(exchange, 404, mapOf("error" to "no such endpoint"))
            } else {
                respond(exchange, 200, body)
            }
        } catch (e: InvalidStateStoreException) {
            // The store is not queryable while the instance is rebalancing or restoring.
            // A real service retries, or falls back to a standby replica.
            respond(exchange, 503, mapOf("error" to "store not available: ${e.message}"))
        } catch (e: Exception) {
            respond(exchange, 500, mapOf("error" to (e.message ?: e::class.java.name)))
        }
    }

    private fun instances(): Any = streams.metadataForAllStreamsClients().map { metadata ->
        mapOf(
            "host" to "${metadata.host()}:${metadata.port()}",
            "stores" to metadata.stateStoreNames(),
            "partitions" to metadata.topicPartitions().map { it.toString() },
        )
    }

    private fun keyValueStore(name: String) = streams.store(
        StoreQueryParameters.fromNameAndType(name, QueryableStoreTypes.keyValueStore<String, Any>()),
    )

    private fun allEntries(name: String): Any = keyValueStore(name).all().use { iterator ->
        iterator.asSequence().map { mapOf("key" to it.key, "value" to it.value) }.toList()
    }

    private fun oneEntry(name: String, key: String): Any =
        mapOf("key" to key, "value" to keyValueStore(name).get(key))

    private fun windows(name: String, key: String): Any {
        val store = streams.store(
            StoreQueryParameters.fromNameAndType(name, QueryableStoreTypes.windowStore<String, Any>()),
        )
        // A window range scan needs an explicit time range: the store keeps only what
        // the retention period allows, and asking for more than that returns nothing.
        val now = Instant.now()
        return store.fetch(key, now.minusSeconds(3600), now).use { iterator ->
            iterator.asSequence().map {
                mapOf(
                    "window_start" to Instant.ofEpochMilli(it.key).toString(),
                    "value" to it.value,
                )
            }.toList()
        }
    }

    private fun respond(exchange: HttpExchange, status: Int, body: Any) {
        val bytes = LabSerdes.mapper.writeValueAsBytes(body)
        exchange.responseHeaders.add("Content-Type", "application/json")
        exchange.sendResponseHeaders(status, bytes.size.toLong())
        exchange.responseBody.use { it.write(bytes) }
    }
}
