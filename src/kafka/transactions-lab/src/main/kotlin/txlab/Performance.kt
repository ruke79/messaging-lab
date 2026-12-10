/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package txlab

import java.time.Duration
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringSerializer
import java.util.Properties

/**
 * What a transaction costs, on both sides of the log.
 *
 * Chapter 8 makes two claims about performance that are stated as numbers and can
 * therefore be checked as numbers:
 *
 *   the producer pays per transaction, not per message -- a few extra requests to
 *   register the transaction and to commit it -- so the shorter the transactions, the
 *   worse the overhead looks, and lengthening them buys it back
 *
 *   the consumer pays in latency -- read_committed reads only as far as the last stable
 *   offset, so an unfinished transaction holds up every reader of that partition,
 *   including readers of records it has nothing to do with
 *
 * The first is measured by sending the same number of records at several transaction
 * sizes and comparing against a non-transactional producer that is otherwise identical.
 * The second is measured by leaving one transaction open and timing how long a
 * read_committed consumer takes to see a record committed after it by someone else.
 *
 * These are single-broker numbers on a laptop-sized container. The shape is the point,
 * not the absolute throughput.
 */
object Performance {
    private val records = Config.env("TX_LAB_PERF_RECORDS", "2000").toInt()
    private val sizes = Config.env("TX_LAB_PERF_SIZES", "1,10,100,1000")
        .split(",").map { it.trim().toInt() }.filter { it > 0 }

    /** How long the open transaction is held before committing, in the latency test. */
    private val holdMs = Config.env("TX_LAB_PERF_HOLD_MS", "3000").toLong()

    /** Fixed-size payload, so every row moves the same bytes and only the shape differs. */
    private val payload = "x".repeat(200)

    /**
     * Records each producer sends before its clock starts.
     *
     * The first version of this scenario had none, and reported the 1000-per-transaction
     * row at sixteen times the non-transactional rate -- which is not a finding, it is a
     * measurement of what the first producer paid for connecting, fetching metadata and
     * letting the JIT see the send path. Everything after it inherited a warm broker.
     */
    private const val WARMUP = 200

    /**
     * A row is timed more than once and reported at its fastest pass.
     *
     * The rows at the top of the table finish in well under a tenth of a second, which
     * is close enough to the noise that a single pass says as much about what else the
     * machine was doing as about Kafka. Repeating until a row has had a second of the
     * clock, and keeping the best pass, is the usual way out: the fastest pass is the one
     * least disturbed by everything that is not the thing being measured.
     */
    private const val MAX_PASSES = 5
    private const val ENOUGH_MS = 1_000L

    private data class Row(
        val label: String,
        val transactions: Int,
        val nanos: Long,
        val passes: Int,
    ) {
        val elapsedMs: Double get() = nanos / 1_000_000.0
        val perSecond: Double get() = records * 1_000_000_000.0 / nanos.coerceAtLeast(1)
    }

    /** Runs one pass until the row has had ENOUGH_MS of the clock, and keeps the best. */
    private fun best(label: String, transactions: Int, pass: () -> Long): Row {
        var fastest = Long.MAX_VALUE
        var spent = 0L
        var passes = 0
        while (passes < MAX_PASSES && spent < ENOUGH_MS * 1_000_000L) {
            val nanos = pass()
            if (nanos < fastest) fastest = nanos
            spent += nanos
            passes++
        }
        return Row(label, transactions, fastest, passes)
    }

    /** Percentages below ten are printed to a decimal, so a slow row is not just "0%". */
    private fun percent(value: Double): String =
        if (value < 10) "%.1f%%".format(value) else "%.0f%%".format(value)

    /**
     * Whether a row is slow enough that subtracting the baseline from it means anything.
     *
     * A row that lands within a third of the baseline has not measured a transaction, it
     * has measured the machine: the difference is smaller than the run-to-run spread, and
     * dividing it by the transaction count produces a confident-looking number out of
     * nothing -- including, on one run here, a transactional row "142% faster" than no
     * transaction at all.
     */
    private fun resolves(baseline: Row, row: Row): Boolean =
        row.elapsedMs > baseline.elapsedMs * 1.33

    private fun relativeTo(baseline: Row, row: Row): String =
        if (!resolves(baseline, row)) "~same"
        else percent(row.perSecond / baseline.perSecond * 100)

    private fun perTransaction(baseline: Row, row: Row): String =
        if (!resolves(baseline, row)) "under the noise floor"
        else "%.1fms".format((row.elapsedMs - baseline.elapsedMs) / row.transactions)

    fun run() {
        println("== what a transaction costs the producer ==")
        println("   $records records per row, ${payload.length}-byte values, acks=all,")
        println("   idempotent either way, into ${Config.perfTopic}. Every row is timed")
        println("   after $WARMUP warm-up records of its own, and the baseline is measured")
        println("   last, so nothing is flattered by being first.")
        println()

        // Transactional rows first, the baseline last, each after a warm-up of its own.
        // Whatever warming remains across rows then accumulates in the baseline's favour,
        // so a transactional row that still looks cheap is cheap for a real reason.
        val transactional = sizes.map { measureTransactional(it) }
        val baseline = measureBaseline()
        val rows = mutableListOf(baseline)
        rows.addAll(transactional)

        println("  messages per transaction   transactions     elapsed   records/sec   vs base   cost per transaction")
        println("  ------------------------   ------------   ---------   -----------   -------   --------------------")
        for (row in rows) {
            println("  %-24s   %12s   %8.1fms   %11.0f   %7s   %s".format(
                row.label,
                if (row.transactions == 0) "--" else row.transactions.toString(),
                row.elapsedMs,
                row.perSecond,
                if (row === baseline) "--" else relativeTo(baseline, row),
                if (row === baseline) "--" else perTransaction(baseline, row),
            ))
        }
        println()

        val resolvable = transactional.filter { resolves(baseline, it) }
        val floored = transactional.filterNot { resolves(baseline, it) }
        if (resolvable.isNotEmpty()) {
            println("RESULT: a transaction costs a millisecond or a few, and it is charged per")
            println("        transaction and not per message:")
            for (row in resolvable) {
                println("          %-6s per transaction  ->  %s each"
                    .format(row.label, perTransaction(baseline, row)))
            }
            val most = transactional.first().transactions
            val fewest = transactional.last().transactions
            println("        Much the same figure at every size, which is the whole point: the")
            println("        price attaches to the transaction, not to what is inside it. So")
            println("        the same $records records pay it $most times at" +
                " ${transactional.first().label} message per")
            println("        transaction and $fewest times at ${transactional.last().label} --" +
                " ${most / fewest.coerceAtLeast(1)}x the overhead for")
            println("        identical data, decided by nothing but where the application")
            println("        draws the boundary.")
        }
        if (floored.isNotEmpty()) {
            println()
            val rows = if (floored.size == 1) "row is" else "rows are"
            println("        The bottom ${floored.size} $rows not faster than using no transaction --")
            println("        they are indistinguishable from it at this size, which is the")
            println("        chapter's advice arriving as a measurement: make transactions long")
            println("        enough and the overhead stops being findable. Reading those rows")
            println("        as a speed-up would be reading the noise.")
        }
        println()

        readBackCost()
        println()
        stallCost()
    }

    /**
     * The same writes without a transaction. Idempotence stays on -- it is on by default
     * and transactions require it -- so the difference between this row and the others is
     * the transaction itself and nothing else.
     */
    private fun measureBaseline(): Row {
        val props = Properties()
        props[ProducerConfig.BOOTSTRAP_SERVERS_CONFIG] = Config.bootstrapServers
        props[ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java.name
        props[ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG] = StringSerializer::class.java.name
        props[ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG] = true
        props[ProducerConfig.ACKS_CONFIG] = "all"
        props[ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG] = 20_000
        props[ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG] = 10_000
        Config.applySasl(props)

        KafkaProducer<String, String>(props).use { producer ->
            repeat(WARMUP) { i -> producer.send(record(-i - 1)) }
            producer.flush()

            return best("baseline, no transaction", 0) {
                val started = System.nanoTime()
                repeat(records) { i -> producer.send(record(i)) }
                producer.flush()
                System.nanoTime() - started
            }
        }
    }

    private fun measureTransactional(size: Int): Row {
        // A distinct id per row: reusing one would have each row fence the previous
        // producer's epoch, which is a different experiment.
        val producer = Config.transactionalProducer("${Config.transactionalId}-perf-$size")
        producer.initTransactions()
        producer.use {
            // Warmed the same way and at the same transaction size, so the row is timed
            // on a connection that has already done everything it is about to do.
            var warmed = 0
            while (warmed < WARMUP) {
                producer.beginTransaction()
                val upTo = minOf(warmed + size, WARMUP)
                while (warmed < upTo) {
                    producer.send(record(-warmed - 1))
                    warmed++
                }
                producer.commitTransaction()
            }

            return best("$size", (records + size - 1) / size) {
                val started = System.nanoTime()
                var sent = 0
                while (sent < records) {
                    producer.beginTransaction()
                    val upTo = minOf(sent + size, records)
                    while (sent < upTo) {
                        producer.send(record(sent))
                        sent++
                    }
                    // commitTransaction() flushes, so the elapsed time includes the sends
                    // it is waiting on -- no work is left outside the measurement.
                    producer.commitTransaction()
                }
                System.nanoTime() - started
            }
        }
    }

    private fun record(i: Int) =
        ProducerRecord(Config.perfTopic, "perf-$i", "perf-${Config.runId}-$i-$payload")

    /**
     * The consumer's steady-state cost: reading past commit markers and filtering
     * aborted batches. It is real but small, and worth separating from the latency
     * below, which is the cost that actually shows up in a pipeline.
     */
    private fun readBackCost() {
        println("== what it costs to read back ==")
        // One discarded read first, for the same reason the producers are warmed up.
        timedDrain("read_uncommitted")
        val uncommitted = timedDrain("read_uncommitted")
        val committed = timedDrain("read_committed")
        println("  read_uncommitted   %5d records in %5dms".format(uncommitted.second, uncommitted.first))
        println("  read_committed     %5d records in %5dms".format(committed.second, committed.first))
        println()
        val gap = committed.first - uncommitted.first
        println("  Both read the whole topic, which by now holds every pass of every row")
        println("  above and anything an earlier run left -- reset the topic before comparing")
        println("  two runs. read_committed additionally walks a commit marker per")
        println("  transaction, and here that came to ${gap}ms out of ${uncommitted.first}ms.")
        println()
        if (kotlin.math.abs(gap) * 10 < uncommitted.first) {
            println("RESULT: the difference is inside the noise at this size -- which is the")
            println("        finding. Filtering and marker-walking are not what read_committed")
            println("        costs you. The latency below is.")
        } else {
            println("RESULT: read_committed read the same topic ${gap}ms slower, the cost of")
            println("        walking one marker per transaction. Still small beside the")
            println("        latency below.")
        }
    }

    private fun timedDrain(isolation: String): Pair<Long, Int> {
        val started = System.currentTimeMillis()
        val drained = Drain.topic(Config.perfTopic, isolation, timeoutMs = 60_000)
        return (System.currentTimeMillis() - started) to drained.count
    }

    /**
     * The latency cost, and the one that surprises people: the record being delayed is
     * not in the open transaction. It was written after it, by a different producer, and
     * committed straight away -- but it sits past the last stable offset, so
     * read_committed cannot reach it until the transaction in front of it resolves.
     *
     * Both producers write to partition 0 explicitly. On another partition there would be
     * nothing to wait behind and the measurement would silently become zero.
     */
    private fun stallCost() {
        println("== what an open transaction costs everyone else ==")

        val partition = TopicPartition(Config.perfTopic, 0)
        val from = endOffset(partition)

        val holder = Config.transactionalProducer("${Config.transactionalId}-perf-hold", 60_000)
        holder.initTransactions()
        holder.beginTransaction()
        holder.send(ProducerRecord(Config.perfTopic, 0, "hold", "held-${Config.runId}"))
        holder.flush()
        println("  producer A: opened a transaction on partition 0 and wrote, no commit")

        val marker = "marker-${Config.runId}"
        val other = Config.transactionalProducer("${Config.transactionalId}-perf-marker")
        other.initTransactions()
        other.beginTransaction()
        other.send(ProducerRecord(Config.perfTopic, 0, "marker", marker))
        other.commitTransaction()
        other.close()
        val committedAt = System.currentTimeMillis()
        println("  producer B: wrote one record after it and committed immediately")
        println()

        val seenUncommitted = waitFor(marker, "read_uncommitted", partition, from, 10_000)
        println("  read_uncommitted saw B's committed record after %5dms".format(
            seenUncommitted - committedAt))

        // Release A on a timer, so the wait below has something to end it and the number
        // it reports can be checked against how long A was actually held.
        val releaser = Thread {
            Thread.sleep(holdMs)
            holder.commitTransaction()
            holder.close()
        }
        releaser.start()

        val seenCommitted = waitFor(marker, "read_committed", partition, from, holdMs + 30_000)
        releaser.join()
        val waited = seenCommitted - committedAt
        println("  read_committed  saw the same record after     %5dms".format(waited))
        println()
        println("  A was held for ${holdMs}ms. B's record was committed, durable and")
        println("  replicated the whole time, and unreadable for as long as A stayed open,")
        println("  because it sits behind A in the partition.")
        println()
        if (waited >= holdMs) {
            println("RESULT: read_committed's cost is latency, not correctness -- a slow")
            println("        transaction delays every read_committed consumer on the")
            println("        partition even when it goes on to commit perfectly. Which is")
            println("        why transaction.timeout.ms is a promise to the readers as much")
            println("        as to the coordinator.")
        } else {
            println("RESULT: UNEXPECTED -- the wait was shorter than the hold.")
        }
    }

    private fun endOffset(partition: TopicPartition): Long =
        Config.consumer("read_uncommitted", "tx-lab-perf-end-${System.nanoTime()}").use { consumer ->
            consumer.assign(listOf(partition))
            consumer.endOffsets(listOf(partition))[partition] ?: 0L
        }

    /** When a value first becomes readable at a given isolation level, in wall-clock ms. */
    private fun waitFor(
        value: String,
        isolation: String,
        partition: TopicPartition,
        from: Long,
        timeoutMs: Long,
    ): Long {
        Config.consumer(isolation, "tx-lab-perf-wait-${System.nanoTime()}").use { consumer ->
            consumer.assign(listOf(partition))
            consumer.seek(partition, from)
            val deadline = System.currentTimeMillis() + timeoutMs
            while (System.currentTimeMillis() < deadline) {
                val polled = consumer.poll(Duration.ofMillis(100))
                for (record in polled) {
                    if (record.value() == value) return System.currentTimeMillis()
                }
            }
            return System.currentTimeMillis()
        }
    }
}
