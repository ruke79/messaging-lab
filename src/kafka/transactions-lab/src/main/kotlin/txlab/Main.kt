/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package txlab

private val scenarios = linkedMapOf<String, Pair<String, () -> Unit>>(
    "fencing" to ("two producers share a transactional.id; the older is fenced" to { Fencing.run() }),
    "abort" to ("an aborted transaction, seen at both isolation levels" to { AbortVisibility.run() }),
    "open" to ("an unfinished transaction holds read_committed at the last stable offset" to { OpenTransaction.run() }),
    "timeout" to ("the coordinator aborts a transaction the producer abandoned" to { TransactionTimeout.run() }),
    "atomic" to ("one transaction across two topics: both, or neither" to { AtomicWrite.run() }),
    "eos" to ("consume-process-produce with offsets inside the transaction" to { ExactlyOnce.run() }),
    "idempotence" to ("the two duplicates an idempotent producer does not remove" to { IdempotenceLimits.run() }),
    "perf" to ("what a transaction costs: per-transaction overhead, and reader latency" to { Performance.run() }),
    "sideeffects" to ("what an abort cannot reach, and who reads rolled-back records" to { SideEffects.run() }),
)

fun main(args: Array<String>) {
    val requested = args.firstOrNull() ?: Config.env("TX_LAB_SCENARIO", "all")

    if (requested == "--list" || requested == "list") {
        println("scenarios:")
        scenarios.forEach { (name, entry) -> println("  %-12s %s".format(name, entry.first)) }
        return
    }

    val chosen =
        if (requested == "all") scenarios.keys.toList()
        else listOf(requested)

    for (name in chosen) {
        val entry = scenarios[name]
        if (entry == null) {
            System.err.println("unknown scenario: $name")
            System.err.println("scenarios: ${scenarios.keys.joinToString(" ")} all")
            kotlin.system.exitProcess(2)
        }
        entry.second()
        println()
    }
}
