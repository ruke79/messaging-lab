/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package consumerlab

import java.util.concurrent.ExecutorService
import java.util.concurrent.Executors

/**
 * Where the worker threads come from, so that the same two models can be run on
 * platform threads and on virtual threads and the difference measured.
 *
 * The two are not interchangeable in what they bound:
 *
 *  - `platform` is a fixed pool of [Config.threads]. The pool size is the ceiling on
 *    how many records are being processed at once, and anything over it waits in the
 *    pool's queue.
 *  - `virtual` gives every task its own thread, so there is no pool and no queue. The
 *    ceiling becomes whatever the model itself allows, and [Config.threads] stops
 *    meaning anything.
 *
 * That difference only shows up where the pool was the ceiling. `naive-pool` submits
 * one task per record, so it is; the article's model submits one task per partition and
 * pauses that partition until the task finishes, so the ceiling there is the partition
 * count and switching the executor changes nothing. Both are worth running: the second
 * is how you find out that a thread is not what was scarce.
 *
 * The work itself is `Thread.sleep` and a synchronous producer send. Sleeping is
 * friendly to a virtual thread -- it unmounts and the carrier goes on to another task --
 * but blocking inside a `synchronized` block is not: before JDK 24 (JEP 491) that pins
 * the carrier for the duration, and the producer has such a path when its buffer fills.
 * This is why the lab is built for two JDKs rather than one; see the lab's document.
 */
object Workers {

    fun newExecutor(namePrefix: String): ExecutorService = when (Config.executor) {
        "platform" -> Executors.newFixedThreadPool(Config.threads)
        "virtual" -> Executors.newThreadPerTaskExecutor(
            Thread.ofVirtual().name("$namePrefix-", 0).factory(),
        )
        else -> throw IllegalStateException(
            "CONSUMER_LAB_EXECUTOR must be platform or virtual, got ${Config.executor}",
        )
    }

    /** What the run should report it used, since `threads` is meaningless for one. */
    fun describe(): String = when (Config.executor) {
        "virtual" -> "virtual (thread per task, no pool)"
        else -> "platform (fixed pool of ${Config.threads})"
    }
}
