/*
 * SPDX-License-Identifier: Apache-2.0
 */

package accounting

import com.fasterxml.jackson.databind.DeserializationFeature
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import com.rabbitmq.client.AMQP
import com.rabbitmq.client.Address
import com.rabbitmq.client.Channel
import com.rabbitmq.client.ConnectionFactory
import com.rabbitmq.client.DefaultConsumer
import com.rabbitmq.client.Envelope
import com.rabbitmq.client.Recoverable
import com.rabbitmq.client.RecoveryListener
import org.apache.logging.log4j.LogManager
import org.apache.logging.log4j.Logger
import java.sql.Connection
import java.sql.DriverManager
import java.sql.SQLException
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlin.system.exitProcess

const val CONSUMER = "accounting"

/** Which replica this is, so a scaled group can be told apart in the logs. */
val INSTANCE: String = System.getenv("HOSTNAME") ?: "single"

private val logger: Logger = LogManager.getLogger(CONSUMER)
private val mapper = jacksonObjectMapper()
    .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)

/** The ladder has to match the retry queues the producer declared. */
val backoff = listOf("5s", "30s", "5m")

data class Order(
    val orderId: String = "",
    val customerId: String = "",
    val amountUnits: Long = 0,
    val currency: String = "",
    val state: String = "",
    /** Set by the test endpoint to make this order fail a given number of times. */
    val failTimes: Int = 0,
)

fun main() {
    val amqpUrl = System.getenv("RABBITMQ_URL") ?: run {
        logger.error("RABBITMQ_URL is not supplied")
        exitProcess(1)
    }
    val dbUrl = System.getenv("JDBC_URL") ?: run {
        logger.error("JDBC_URL is not supplied")
        exitProcess(1)
    }
    val prefetch = System.getenv("PREFETCH_COUNT")?.toIntOrNull() ?: 20
    // Stands in for work that takes real time, so the effect of prefetch and of
    // adding replicas is visible instead of being lost in the noise.
    val processingDelay = System.getenv("PROCESSING_DELAY_MS")?.toLongOrNull() ?: 0L

    // One url, or a comma separated cluster. The first entry carries the
    // credentials and the vhost; the others only have to name a node.
    val amqpUrls = amqpUrl.split(",").map(String::trim).filter(String::isNotEmpty)
    val factory = ConnectionFactory().apply {
        setUri(amqpUrls.first())
        // Recover from a dropped connection without losing the consumer, but leave
        // topology alone: the producer owns it.
        isAutomaticRecoveryEnabled = true
        isTopologyRecoveryEnabled = true
    }
    // Handing the client a list is all that is needed for a node to be able to
    // stop: it picks one that answers, on the first connection and on every
    // recovery attempt after that.
    val addresses = amqpUrls.map { Address.parseAddress(it.substringAfterLast('@').substringBefore('/')) }

    val database = connectDatabase(dbUrl)
    val connection = factory.newConnection(addresses, CONSUMER)

    // Recovery is silent by default, and silence around an outage is what made the
    // equivalent problem in the C# consumer take so long to find. This client's
    // recovery is safe for a consumer -- see the note below -- but that is a property
    // worth being able to confirm from a log rather than assume.
    connection.addShutdownListener { cause ->
        if (cause.isInitiatedByApplication) {
            logger.info("connection closed on shutdown")
        } else {
            logger.warn("connection lost: ${cause.reason}")
        }
    }
    (connection as? Recoverable)?.addRecoveryListener(object : RecoveryListener {
        override fun handleRecoveryStarted(recoverable: Recoverable) {
            logger.warn("recovering the connection")
        }

        override fun handleRecovery(recoverable: Recoverable) {
            // Deliveries that were outstanding when the connection died cannot be
            // acknowledged: their tags belong to the dead channel, and this client
            // discards such an acknowledgement silently rather than throwing. The
            // broker has already requeued those messages, so they arrive again -- which
            // is safe here only because processed_message makes handling them twice a
            // no-op. Deliveries that arrive after this point acknowledge normally,
            // because the client shifts their tags by the same offset it subtracts on
            // acknowledgement. That is the difference from the C# client, which drops
            // the acknowledgement without shifting the delivery, and stops for good.
            logger.info("connection recovered; anything in flight will be redelivered")
        }
    })
    val channel = connection.createChannel()

    // Without this the broker pushes the whole queue at one consumer, which both
    // starves its peers and holds every one of those messages in its memory.
    channel.basicQos(prefetch)
    // Needed so a copy sent to a retry queue can be confirmed durable before the
    // original delivery is acknowledged.
    channel.confirmSelect()

    val done = CountDownLatch(1)
    Runtime.getRuntime().addShutdownHook(Thread {
        logger.info("shutdown requested, stopping the consumer")
        runCatching { channel.close() }
        runCatching { connection.close() }
        runCatching { database.close() }
        done.countDown()
    })

    channel.basicConsume(CONSUMER, false, Handler(channel, database, processingDelay))
    logger.info("consuming $CONSUMER as $INSTANCE with prefetch $prefetch")

    done.await()
}

private class Handler(
    private val channel: Channel,
    private val database: Connection,
    private val processingDelay: Long,
) : DefaultConsumer(channel) {

    override fun handleDelivery(
        consumerTag: String,
        envelope: Envelope,
        properties: AMQP.BasicProperties,
        body: ByteArray,
    ) {
        val messageId = properties.messageId ?: envelope.deliveryTag.toString()
        val attempt = (properties.headers?.get("x-retry-attempt") as? Number)?.toInt() ?: 0

        val order = try {
            mapper.readValue(body, Order::class.java)
        } catch (e: Exception) {
            // No number of retries turns this into an order. Rejecting without
            // requeue hands it to the queue's dead letter exchange, and the broker
            // records why in the x-death header.
            logger.error("rejecting $messageId, it is not an order", e)
            channel.basicReject(envelope.deliveryTag, false)
            return
        }

        try {
            if (alreadyProcessed(messageId)) {
                logger.info("skipping $messageId for order ${order.orderId}, already recorded")
                channel.basicAck(envelope.deliveryTag, false)
                return
            }

            // A retry ladder means a message can arrive more than once, so failing
            // on purpose has to stop once the ladder has done its job.
            if (order.failTimes > attempt) {
                throw SQLException("order ${order.orderId} asked to fail on attempt $attempt")
            }

            if (processingDelay > 0) {
                Thread.sleep(processingDelay)
            }
            record(messageId, order)
            channel.basicAck(envelope.deliveryTag, false)
            logger.info("$INSTANCE recorded order ${order.orderId} on attempt $attempt")
        } catch (e: SQLException) {
            retryOrGiveUp(envelope, properties, body, order, attempt, e)
        }
    }

    private fun retryOrGiveUp(
        envelope: Envelope,
        properties: AMQP.BasicProperties,
        body: ByteArray,
        order: Order,
        attempt: Int,
        cause: Exception,
    ) {
        val next = properties.builder()
            .headers((properties.headers ?: emptyMap()) + mapOf("x-retry-attempt" to attempt + 1))
            .deliveryMode(2)
            .build()

        val target = if (attempt < backoff.size) {
            "$CONSUMER.retry.${backoff[attempt]}"
        } else {
            null
        }

        if (target == null) {
            logger.error("giving up on order ${order.orderId} after $attempt attempts", cause)
            channel.basicPublish(deadExchange(), "dead.$CONSUMER", next, body)
        } else {
            logger.warn("order ${order.orderId} failed on attempt $attempt, retrying via $target", cause)
            // Default exchange with the queue name as the routing key delivers
            // straight into that queue.
            channel.basicPublish("", target, next, body)
        }

        // Confirm the copy is durable before releasing the original, otherwise a
        // crash in between drops the order entirely.
        channel.waitForConfirmsOrDie(CONFIRM_TIMEOUT_MS)
        channel.basicAck(envelope.deliveryTag, false)
    }

    private fun alreadyProcessed(messageId: String): Boolean =
        database.prepareStatement(
            "SELECT 1 FROM processed_message WHERE message_id = ? AND consumer = ?"
        ).use { statement ->
            statement.setString(1, messageId)
            statement.setString(2, CONSUMER)
            statement.executeQuery().use { it.next() }
        }

    /**
     * The entry and the record of having handled the message commit together, so a
     * redelivery after the ack was lost cannot double count the order.
     */
    private fun record(messageId: String, order: Order) {
        database.autoCommit = false
        try {
            database.prepareStatement(
                "INSERT INTO accounting_entry (order_id, amount_units, currency) VALUES (?, ?, ?) " +
                    "ON CONFLICT (order_id) DO NOTHING"
            ).use { statement ->
                statement.setString(1, order.orderId)
                statement.setLong(2, order.amountUnits)
                statement.setString(3, order.currency)
                statement.executeUpdate()
            }
            database.prepareStatement(
                "INSERT INTO processed_message (message_id, consumer) VALUES (?, ?) " +
                    "ON CONFLICT (message_id) DO NOTHING"
            ).use { statement ->
                statement.setString(1, messageId)
                statement.setString(2, CONSUMER)
                statement.executeUpdate()
            }
            database.commit()
        } catch (e: SQLException) {
            database.rollback()
            throw e
        } finally {
            database.autoCommit = true
        }
    }
}

private const val CONFIRM_TIMEOUT_MS = 10_000L

private fun deadExchange(): String = System.getenv("DEAD_EXCHANGE") ?: "orders.dead"

private fun connectDatabase(url: String): Connection {
    var last: Exception? = null
    repeat(30) {
        try {
            return DriverManager.getConnection(url)
        } catch (e: SQLException) {
            last = e
            TimeUnit.SECONDS.sleep(1)
        }
    }
    logger.error("cannot reach the database", last)
    exitProcess(1)
}
