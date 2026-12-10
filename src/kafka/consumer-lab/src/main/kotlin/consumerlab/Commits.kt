/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package consumerlab

import java.time.Duration
import java.util.Properties
import org.apache.kafka.clients.admin.Admin
import org.apache.kafka.clients.admin.AdminClientConfig
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.clients.consumer.OffsetAndMetadata
import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.StringDeserializer

/**
 * Chapter 4's offset commits, made runnable.
 *
 * The chapter's claims about committing are specific enough to check: the offset a
 * consumer commits is the next one to read rather than the last one read; automatic
 * commits leave a window of processed-but-uncommitted work, and can also commit work
 * that has not happened; a synchronous commit blocks and an asynchronous one does not;
 * and a retried asynchronous commit can move the group backwards.
 *
 * Every scenario here works on one partition. That is not a simplification of the
 * mechanism -- offsets are per partition, and one of them is the whole story -- but it
 * does make the arithmetic legible: an offset in the output is a record number.
 *
 * Two of the scenarios need a consumer that dies without tidying up, because a clean
 * close() commits and there would be nothing to see. They get one: Runtime.halt() ends
 * the JVM with no shutdown hooks and no final commit, which is what a crash looks like
 * to the group coordinator. Those scenarios therefore run in two phases -- `crash` and
 * `check` -- and consumer-lab.sh runs both.
 */
object Commits {
    private val topic = Config.env("CONSUMER_LAB_COMMITS_TOPIC", "consumer-lab.commits")

    /**
     * Shared by both phases of a two-phase scenario, so the second can find what the
     * first processed. consumer-lab.sh passes the same value to both.
     */
    private val runId = Config.env("CONSUMER_LAB_COMMITS_RUN", java.lang.Long.toString(System.currentTimeMillis(), 36))

    private val scenarios = linkedMapOf(
        "offset" to "what number a commit actually stores",
        "autocommit" to "how much processed work an automatic commit leaves uncommitted",
        "earlycommit" to "how an automatic commit acknowledges work that never happened",
        "cost" to "what commitSync costs that commitAsync does not",
        "backwards" to "why a failed commitAsync must not be retried",
        "specific" to "committing mid-batch, and the +1 that is easy to leave off",
    )

    fun run(args: List<String>) {
        // The threading models keep the consumer's group-membership logging on because
        // evictions are their subject. Here it is noise between the numbers.
        org.apache.logging.log4j.core.config.Configurator.setLevel(
            "org.apache.kafka", org.apache.logging.log4j.Level.WARN)

        val name = args.firstOrNull() ?: "all"
        if (name == "list" || name == "--list") {
            println("commit scenarios:")
            scenarios.forEach { (k, v) -> println("  %-12s %s".format(k, v)) }
            return
        }
        val phase = args.getOrNull(1) ?: ""
        val chosen = if (name == "all") scenarios.keys.toList() else listOf(name)
        for (s in chosen) {
            when (s) {
                "offset" -> offset()
                "autocommit" -> autoCommit(phase)
                "earlycommit" -> earlyCommit(phase)
                "cost" -> cost()
                "backwards" -> backwards()
                "specific" -> specific()
                else -> {
                    System.err.println("unknown commit scenario: $s")
                    System.err.println("scenarios: ${scenarios.keys.joinToString(" ")} all")
                    kotlin.system.exitProcess(2)
                }
            }
            println()
        }
    }

    // ------------------------------------------------------------------ scenarios

    /**
     * The committed offset is the next record to read, not the last one read. It sounds
     * like a detail until you commit by hand, at which point being one out means either
     * reprocessing a record on every restart or skipping one.
     */
    private fun offset() {
        println("== what number does a commit actually store? ==")
        val group = groupFor("offset")
        val base = seed(10)
        println("   seeded 10 records at offsets $base..${base + 9}, group $group")
        println()

        newConsumer(group, autoCommit = false).use { consumer ->
            val partition = TopicPartition(topic, 0)
            consumer.assign(listOf(partition))
            consumer.seek(partition, base)

            val read = drain(consumer, 10)
            val last = read.last()
            consumer.commitSync()

            val committed = consumer.committed(setOf(partition))[partition]?.offset()
            println("  last record read           : offset $last")
            println("  consumer.position()        : ${consumer.position(partition)}")
            println("  consumer.committed()       : $committed")
            println("  end of the partition       : ${endOffset()}")
            println()

            var ok = true
            ok = check(committed == last + 1,
                "the commit stored ${last + 1}, one past the last record read -- " +
                    "it is where to resume, not where you stopped") && ok
            ok = check(consumer.position(partition) == committed,
                "position() and committed() agree: both are the next offset to fetch") && ok
            verdict(ok,
                "An offset is a resume point. Commit the offset you just processed " +
                    "instead of that offset plus one and every restart redelivers it.")
        }
    }

    /**
     * What an automatic commit leaves behind.
     *
     * enable.auto.commit does not commit when a record is finished; it commits inside
     * poll(), at most once per auto.commit.interval.ms. Between two of those the
     * application has processed records the group has no record of, and a crash in that
     * window reprocesses every one of them.
     */
    private fun autoCommit(phase: String) {
        val group = groupFor("autocommit")
        val intervalMs = Config.env("CONSUMER_LAB_COMMITS_INTERVAL_MS", "5000").toInt()
        val records = Config.env("CONSUMER_LAB_COMMITS_RECORDS", "80").toInt()
        val perRecordMs = Config.env("CONSUMER_LAB_COMMITS_WORK_MS", "100").toLong()

        if (phase != "check") {
            println("== the window an automatic commit leaves open ==")
            val base = seed(records)
            println("   auto.commit.interval.ms=$intervalMs, ${perRecordMs}ms per record, ten per poll,")
            println("   $records records from offset $base, group $group")
            println()

            // Ten per poll, so a poll -- and therefore a chance to auto-commit -- comes
            // round about once a second and the window can be watched filling.
            val consumer = newConsumer(group, autoCommit = true,
                autoCommitIntervalMs = intervalMs, maxPoll = 10)
            val partition = TopicPartition(topic, 0)
            consumer.assign(listOf(partition))
            consumer.seek(partition, base)

            var processed = 0
            val started = System.currentTimeMillis()
            while (processed < records) {
                val polled = consumer.poll(Duration.ofMillis(500))
                if (polled.isEmpty) continue
                val committed = consumer.committed(setOf(partition))[partition]?.offset() ?: base
                for (record in polled) {
                    Thread.sleep(perRecordMs)
                    recordProcessed(record.offset())
                    processed++
                }
                val last = polled.records(partition).last().offset()
                println("    %5.1fs  processed through %5d   committed %5d   at risk %3d"
                    .format((System.currentTimeMillis() - started) / 1000.0,
                        last, committed, last + 1 - committed))
            }
            println()
            println("  processed $processed records, then died without closing.")
            flushProcessed()
            // No close(), no commit, no shutdown hook: the group keeps whatever the last
            // interval stored, which is the point.
            Runtime.getRuntime().halt(0)
        }

        println("== what the next consumer in the group re-reads ==")
        val processedOffsets = processedOffsets()
        val committed = committedOffset(group)
        val redelivered = readFrom(group, committed).toSet()
        val duplicates = processedOffsets intersect redelivered

        println("  processed before the crash : ${processedOffsets.size} records")
        println("  committed offset           : $committed")
        println("  redelivered to the next    : ${redelivered.size} records")
        println("  of those, already processed: ${duplicates.size}")
        println()
        val ok = check(duplicates.isNotEmpty() && duplicates.size == redelivered.size,
            "${duplicates.size} records will be processed twice -- everything finished " +
                "since the last automatic commit")
        verdict(ok,
            "Automatic commits are not wrong, they are a bound: at most " +
                "auto.commit.interval.ms worth of work is redone. Shorten the interval " +
                "to shrink the window, or commit yourself to close it.")
    }

    /**
     * The other half of automatic commits, and the one that actually loses data.
     *
     * The commit happens inside poll(), and it commits everything the previous poll
     * returned -- not everything the application has finished. Hand a batch to something
     * asynchronous and poll again, and the offsets move past work that has not happened.
     */
    private fun earlyCommit(phase: String) {
        val group = groupFor("earlycommit")
        val records = Config.env("CONSUMER_LAB_COMMITS_RECORDS", "60").toInt()

        if (phase != "check") {
            println("== an automatic commit acknowledges the poll, not the work ==")
            val base = seed(records)
            println("   $records records from offset $base, group $group,")
            println("   auto.commit.interval.ms=100 so the second poll definitely commits")
            println()

            val consumer = newConsumer(group, autoCommit = true, autoCommitIntervalMs = 100)
            val partition = TopicPartition(topic, 0)
            consumer.assign(listOf(partition))
            consumer.seek(partition, base)

            val first = consumer.poll(Duration.ofSeconds(10))
            println("  first poll returned ${first.count()} records")

            // The application "starts" them all and finishes a few, exactly as a hand-off
            // to a thread pool would leave it.
            var finished = 0
            for (record in first) {
                if (finished >= 5) break
                recordProcessed(record.offset())
                finished++
            }
            println("  finished $finished of them, then polled again")

            Thread.sleep(300)
            consumer.poll(Duration.ofMillis(500))
            val committed = consumer.committed(setOf(partition))[partition]?.offset()
            println("  committed offset is now $committed")
            println()
            println("  The second poll committed the first poll's records. Five were")
            println("  processed. The rest were not, and the group says they were.")
            flushProcessed()
            Runtime.getRuntime().halt(0)
        }

        println("== what the next consumer never sees ==")
        val processedOffsets = processedOffsets()
        val committed = committedOffset(group)
        val base = processedOffsets.minOrNull() ?: 0
        val skipped = (base until committed).filterNot { it in processedOffsets }

        println("  processed before the crash : ${processedOffsets.size} records")
        println("  committed offset           : $committed")
        println("  never processed, never to  : ${skipped.size} records")
        println("    offsets ${skipped.take(3).joinToString(", ")}${if (skipped.size > 3) " ..." else ""}")
        println()
        val ok = check(skipped.isNotEmpty(),
            "${skipped.size} records were committed without being processed, so no " +
                "consumer in this group will ever be given them")
        verdict(ok,
            "This is the failure automatic commits are actually dangerous for. " +
                "Duplicates you can design around; records the group has marked done " +
                "and nobody did are gone without a trace.")
    }

    /**
     * What the two commit calls cost the poll loop, since that is the reason to prefer
     * one over the other.
     *
     * The first version of this timed two hundred commitAsync() calls back to back and
     * found them nearly as slow as commitSync(), which is true and beside the point: with
     * no poll() between them the requests queue up on the coordinator connection and
     * each call ends up waiting for the last. The chapter's claim is about a loop that
     * polls, processes, commits and polls again -- so that is the loop here, and what is
     * timed is the commit call, which is the part the application is stuck in.
     */
    private fun cost() {
        println("== what a commit costs the poll loop ==")
        val batches = Config.env("CONSUMER_LAB_COMMITS_BATCHES", "200").toInt()
        val base = seed(1)
        println("   $batches iterations of poll-then-commit per strategy, warmed up first")
        println()

        val strategies = listOf(
            "commitSync each iteration",
            "commitAsync each iteration, commitSync once at the end",
        )
        val blocked = linkedMapOf<String, Long>()
        val total = linkedMapOf<String, Long>()
        for ((i, strategy) in strategies.withIndex()) {
            val group = groupFor("cost-$i")
            newConsumer(group, autoCommit = false).use { consumer ->
                val partition = TopicPartition(topic, 0)
                consumer.assign(listOf(partition))
                consumer.seek(partition, base)
                drain(consumer, 1)

                // The first commit of a group pays for finding the coordinator.
                repeat(5) { consumer.commitSync() }

                var inCommit = 0L
                val started = System.nanoTime()
                repeat(batches) {
                    // The loop's own poll. It carries the previous asynchronous commit
                    // out and its response back; the synchronous one needs no help.
                    consumer.poll(Duration.ofMillis(1))
                    val t = System.nanoTime()
                    if (i == 0) consumer.commitSync() else consumer.commitAsync { _, _ -> }
                    inCommit += System.nanoTime() - t
                }
                // Part of the pattern, and what makes the total honest: every
                // asynchronous commit has completed by the time it returns.
                if (i != 0) {
                    val t = System.nanoTime()
                    consumer.commitSync()
                    inCommit += System.nanoTime() - t
                }
                total[strategy] = System.nanoTime() - started
                blocked[strategy] = inCommit
            }
        }

        println("  %-56s %10s   %10s".format("", "in commit", "loop total"))
        for (strategy in strategies) {
            println("  %-56s %8.1fms   %8.1fms".format(
                strategy, blocked.getValue(strategy) / 1e6, total.getValue(strategy) / 1e6))
        }
        println()
        val sync = blocked.getValue(strategies[0])
        val async = blocked.getValue(strategies[1])
        val ratio = sync.toDouble() / async.coerceAtLeast(1)
        // Reported rather than pinned: the ratio has come out between four and five
        // times across runs, and asserting the number this run happened to produce
        // would make an honest rerun look like a regression. What is asserted is the
        // direction, which is the claim -- one call waits for the broker and the other
        // does not, so the gap is a factor rather than a few percent.
        val ok = check(async * 2 < sync,
            "the loop spent %.1fms inside commitSync and %.1fms inside commitAsync, %.1fx"
                .format(sync / 1e6, async / 1e6, ratio) +
                " -- one waits for the broker every time, the other never does")
        verdict(ok,
            "commitSync blocks the loop for a round trip per commit and retries " +
                "until it succeeds. commitAsync returns at once and promises nothing. " +
                "The loop wants the second; the shutdown wants the first, once, so " +
                "the last position is definitely stored.")
    }

    /**
     * Why the chapter says never to retry a failed asynchronous commit.
     *
     * The failure is staged here -- a commit cannot be made to fail on demand -- but the
     * call sequence is exactly a naive retry's: commit an offset, commit a later one,
     * then send the first again because its callback reported an error. The broker has
     * no notion of a commit being stale. It stores the last one it is given.
     */
    private fun backwards() {
        println("== why a retried commitAsync walks the group backwards ==")
        val group = groupFor("backwards")
        val base = seed(100)
        println("   100 records from offset $base, group $group")
        println()

        val partition = TopicPartition(topic, 0)
        newConsumer(group, autoCommit = false).use { consumer ->
            consumer.assign(listOf(partition))
            consumer.seek(partition, base)
            drain(consumer, 100)

            // Three commits, in the order a naive retry sends them. They are synchronous
            // here so the order on the wire is not in question; asynchronous commits
            // travel the same connection in the same order, which is exactly why the
            // retry arrives last.
            consumer.commitSync(mapOf(partition to OffsetAndMetadata(base + 50)))
            println("  committed ${base + 50}  -- the one whose callback will report failure")
            consumer.commitSync(mapOf(partition to OffsetAndMetadata(base + 100)))
            println("  committed ${base + 100} -- processing moved on meanwhile")
            consumer.commitSync(mapOf(partition to OffsetAndMetadata(base + 50)))
            println("  committed ${base + 50}  -- the retry, sent because the callback said so")
            println()
        }

        val committed = committedOffset(group)
        val replayed = readFrom(group, committed).size
        println("  committed offset now : $committed")
        println("  the next consumer re-reads : $replayed records")
        println()
        val ok = check(committed == base + 50 && replayed == 50,
            "the group went back 50 records: the late commit of an older offset won, " +
                "because the broker stores the last commit it is given rather than the " +
                "largest")
        verdict(ok,
            "A commit is not an acknowledgement that can be repeated safely. Retry a " +
                "failed commitAsync and you may overwrite a newer one -- so do not: " +
                "commitAsync in the loop and let the next commit carry the offset " +
                "forward, and commitSync once at the end.")
    }

    /**
     * Committing in the middle of a batch, and the mistake that is one character wide.
     */
    private fun specific() {
        println("== committing a specific offset, and the +1 ==")
        val partition = TopicPartition(topic, 0)
        println()

        val starts = mutableMapOf<Long, Pair<Long, Long>>()
        for (offBy in listOf(1L, 0L)) {
            val group = groupFor("specific-$offBy")
            val base = seed(20)
            var last = -1L
            newConsumer(group, autoCommit = false).use { consumer ->
                consumer.assign(listOf(partition))
                consumer.seek(partition, base)
                last = drain(consumer, 10).last()
                // Mid-batch: ten of twenty are done, and this is the commit for them.
                consumer.commitSync(mapOf(partition to OffsetAndMetadata(last + offBy)))
            }
            val committed = committedOffset(group)
            val next = readFrom(group, committed, limit = 1).first()
            starts[offBy] = last to next
            val label = if (offBy == 1L) "offset + 1" else "offset"
            println("  processed through %d, committed %-10s -> next consumer starts at %d"
                .format(last, label, next))
        }
        println()
        val (lastRight, nextRight) = starts.getValue(1L)
        val (lastWrong, nextWrong) = starts.getValue(0L)
        var ok = check(nextRight == lastRight + 1,
            "committing offset + 1 resumes at the first record not yet processed")
        ok = check(nextWrong == lastWrong,
            "committing the record's own offset hands the last processed record to " +
                "the next consumer again -- on every restart, not just once") && ok
        verdict(ok,
            "commitSync(Map) is how to commit mid-batch, for batches large enough " +
                "that redoing all of them hurts. The value is where to resume, so it " +
                "is always the record's offset plus one.")
    }

    // -------------------------------------------------------------------- helpers

    private fun groupFor(scenario: String) = "consumer-lab.commits.$scenario.$runId"

    /** Writes n records and returns the offset of the first one. */
    private fun seed(n: Int): Long {
        val start = endOffset()
        KafkaProducer<String, String>(Config.producerProperties()).use { producer ->
            repeat(n) { i -> producer.send(ProducerRecord(topic, 0, "k$i", "$runId-$i")) }
            producer.flush()
        }
        return start
    }

    private fun newConsumer(
        group: String,
        autoCommit: Boolean,
        autoCommitIntervalMs: Int = 5000,
        maxPoll: Int = 50,
    ): KafkaConsumer<String, String> {
        val props = Properties()
        props[ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG] = Config.bootstrapServers
        props[ConsumerConfig.GROUP_ID_CONFIG] = group
        props[ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG] = StringDeserializer::class.java.name
        props[ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG] = StringDeserializer::class.java.name
        props[ConsumerConfig.AUTO_OFFSET_RESET_CONFIG] = "earliest"
        props[ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG] = autoCommit
        props[ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG] = autoCommitIntervalMs
        props[ConsumerConfig.MAX_POLL_RECORDS_CONFIG] = maxPoll
        Config.applySasl(props)
        return KafkaConsumer(props)
    }

    private fun drain(consumer: KafkaConsumer<String, String>, want: Int): List<Long> {
        val offsets = mutableListOf<Long>()
        val deadline = System.currentTimeMillis() + 15_000
        while (offsets.size < want && System.currentTimeMillis() < deadline) {
            for (record in consumer.poll(Duration.ofMillis(500))) {
                offsets.add(record.offset())
                if (offsets.size >= want) break
            }
        }
        return offsets
    }

    /** What a fresh member of the group would be handed, starting from `from`. */
    private fun readFrom(group: String, from: Long, limit: Int = 10_000): List<Long> {
        newConsumer("$group-reader", autoCommit = false).use { consumer ->
            val partition = TopicPartition(topic, 0)
            consumer.assign(listOf(partition))
            consumer.seek(partition, from)
            val end = endOffset()
            val offsets = mutableListOf<Long>()
            val deadline = System.currentTimeMillis() + 15_000
            while (consumer.position(partition) < end && offsets.size < limit &&
                System.currentTimeMillis() < deadline) {
                for (record in consumer.poll(Duration.ofMillis(500))) {
                    offsets.add(record.offset())
                    if (offsets.size >= limit) break
                }
            }
            return offsets
        }
    }

    private fun admin(): Admin {
        val props = Properties()
        props[AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG] = Config.bootstrapServers
        Config.applySasl(props)
        return Admin.create(props)
    }

    private fun endOffset(): Long =
        newConsumer("consumer-lab.commits.end.$runId", autoCommit = false).use { consumer ->
            val partition = TopicPartition(topic, 0)
            consumer.assign(listOf(partition))
            consumer.endOffsets(listOf(partition))[partition] ?: 0L
        }

    private fun committedOffset(group: String): Long = admin().use { admin ->
        admin.listConsumerGroupOffsets(group)
            .partitionsToOffsetAndMetadata().get()[TopicPartition(topic, 0)]?.offset() ?: -1
    }

    // The processed topic is how the check phase learns what the crashed phase managed
    // to finish: the crash takes the process with it, so nothing in memory survives.
    private val processedProducer by lazy {
        KafkaProducer<String, String>(Config.producerProperties())
    }

    private fun recordProcessed(offset: Long) {
        processedProducer.send(
            ProducerRecord(Config.processedTopic, "commits-$runId", offset.toString()))
    }

    private fun flushProcessed() = processedProducer.flush()

    private fun processedOffsets(): Set<Long> {
        newConsumer("consumer-lab.commits.processed.$runId", autoCommit = false).use { consumer ->
            val partitions = consumer.partitionsFor(Config.processedTopic)
                .map { TopicPartition(it.topic(), it.partition()) }
            consumer.assign(partitions)
            consumer.seekToBeginning(partitions)
            val ends = consumer.endOffsets(partitions)
            val offsets = mutableSetOf<Long>()
            val deadline = System.currentTimeMillis() + 15_000
            while (System.currentTimeMillis() < deadline) {
                if (partitions.all { consumer.position(it) >= (ends[it] ?: 0L) }) break
                for (record in consumer.poll(Duration.ofMillis(500))) {
                    if (record.key() == "commits-$runId") offsets.add(record.value().toLong())
                }
            }
            return offsets
        }
    }

    private fun check(condition: Boolean, message: String): Boolean {
        if (message.isNotEmpty()) {
            println(if (condition) "  PASS  $message" else "  FAIL  $message")
        }
        return condition
    }

    private fun verdict(ok: Boolean, text: String) {
        println()
        if (!ok) {
            println("RESULT: UNEXPECTED -- see the numbers above.")
            return
        }
        println("RESULT: " + text.chunkedWords(68).joinToString("\n        "))
    }

    private fun String.chunkedWords(width: Int): List<String> {
        val out = mutableListOf<String>()
        var line = StringBuilder()
        for (word in split(" ")) {
            if (line.isNotEmpty() && line.length + 1 + word.length > width) {
                out.add(line.toString()); line = StringBuilder()
            }
            if (line.isNotEmpty()) line.append(' ')
            line.append(word)
        }
        if (line.isNotEmpty()) out.add(line.toString())
        return out
    }
}
