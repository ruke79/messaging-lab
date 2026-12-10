<!-- Copyright The OpenTelemetry Authors -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Multi-threaded message consumption

An implementation of the threading models described in Igor Buzatović's
[Multi-Threaded Message Consumption with the Apache Kafka Consumer][article]
(Confluent, August 2020), built against this demo's broker so the differences between
them can be measured instead of argued about.

[article]: https://www.confluent.io/blog/kafka-consumer-multi-threaded-messaging/

The lab is opt-in. It adds no service to the demo; nothing here runs unless you
ask for it.

```shell
# The file set the demo is already running with, plus the lab. Naming the service is
# not optional: a bare `up -d` against a narrower file set than the running demo
# recreates services whose resolved config differs -- otel-collector loses its
# observability config that way.
COMPOSE="docker compose --env-file .env --env-file .env.override \
  -f compose.yaml -f compose.full.yaml -f compose.observability.yaml -f compose.extras.yaml"

$COMPOSE -f compose.kafka-consumer.yaml build consumer-lab
$COMPOSE -f compose.kafka-consumer.yaml up -d consumer-lab

./src/kafka/consumer-lab.sh topics
./src/kafka/consumer-lab.sh seed 300
./src/kafka/consumer-lab.sh run multi-threaded
```

Everything below was measured on a four-core machine against a single-broker
demo, on a three-partition topic of 300 records with each record taking 100–150
ms to process. Your numbers will differ; the relationships between them should
not. To reproduce all of it at once:

```shell
./test/kafka-consumer-tests.sh                 # all six
./test/kafka-consumer-tests.sh poll-interval   # or one of them
```

Each is a scenario with assertions rather than output to read. They seed their
own topic, so none of them needs the demo's `orders` traffic, a feature flag or
a load generator:

| scenario | what it asserts |
| --- | --- |
| `models` | the three models on the same 300 records: `naive-pool` runs one partition on several threads at once and reorders it; the other two keep one thread per partition; `thread-per-consumer` blocks the poll loop while the others keep it free |
| `poll-interval` | a batch that cannot finish inside `max.poll.interval.ms` costs `thread-per-consumer` its group membership, and costs `multi-threaded` nothing |
| `pause` | removing only `KafkaConsumer.pause()` from the article's model lets a second task start on a partition that is still being processed |
| `rebalance` | a second instance joins: the `ConsumerRebalanceListener` holds duplicates down, and without it the rebalance reprocesses from the last periodic commit |
| `crash` | `SIGKILL` with records in flight: `naive-pool` loses records whose offsets were committed before the work happened; `multi-threaded` repeats records instead of losing them |
| `retry` | retry-until-success on the poll thread costs the membership; off the poll thread it does not |

`poll-interval` is the one worth knowing about beyond this lab, because it is
also how chapter 4's slow-consumer eviction is reproduced without the demo
running. A hundred records a poll at about 125ms each is roughly 12 seconds of
work against a 10-second deadline:

```text
thread-per-consumer: evictions=6 processed=300
  PASS  thread-per-consumer was evicted for missing the poll deadline
multi-threaded: evictions=0 processed=300
  PASS  multi-threaded finished all 300 records without an eviction
```

Same work, same deadline, same records — one model is evicted six times and the
other never notices. The eviction itself shows up in the client's own logging
as two lines at different levels, which matters when looking for it in a
service that filters Kafka's logger:

```text
WARN  ConsumerCoordinator - consumer poll timeout has expired. This means the
      time between subsequent calls to poll() was longer than the configured
      max.poll.interval.ms ...
INFO  ConsumerCoordinator - Member ... sending LeaveGroup request to
      coordinator ... due to consumer poll timeout has expired.
```

---

## The problem

The Kafka consumer is not thread safe, so the usual shape of a consumer
application is one thread per consumer: an infinite loop that polls and then
processes what it polled. This is a good design. Records from a partition are
handled by the thread that fetched them, in the order the partition holds them,
so per-partition **processing order** is free. Offsets are committed inside
`poll()` and only for records returned by a *previous* poll, so
**at-least-once** delivery is free too.

What it cannot do is take a long time over a record. The gap between two
`poll()` calls is capped by `max.poll.interval.ms` (five minutes by default).
Exceed it and the broker declares the member dead and rebalances the group —
while the member is still working.

You can tune around this with a smaller `max.poll.records` or a larger
`max.poll.interval.ms`, and when processing time is predictable that is the
right answer. When it is not — because processing waits on an external system
whose latency you do not control — the article's answer is to stop processing on
the poll thread at all.

## The three models

| model | what it does |
| --- | --- |
| `thread-per-consumer` | The baseline. One thread polls and processes. |
| `naive-pool` | Every record handed to a thread pool, auto commit left on. The approach the article names and rejects. |
| `multi-threaded` | The article's design: one task per partition on a fixed pool, the partition paused while its task runs, offsets tracked by the task and committed by the poll thread. |

### Measured, same 300 records

```text
thread-per-consumer: rate=7.9/s   maxPerPartition=1  outOfOrder=0   maxPollGapMs=12908
naive-pool:          rate=29.1/s  maxPerPartition=4  outOfOrder=53  maxPollGapMs=119
multi-threaded:      rate=20.8/s  maxPerPartition=1  outOfOrder=0   maxPollGapMs=104
```

Three things to read out of that.

**`maxPollGapMs`** is the longest observed gap between two polls — the number
`max.poll.interval.ms` is compared against. The single-threaded model spent 12.9
seconds inside one batch. Both threaded models kept it near the poll timeout,
which is the entire motivation for the design.

**`maxPerPartition`** is the largest number of threads that were ever processing
records from one partition at the same time. `naive-pool` reached 4 and
reordered 53 records. That is not a tuning artefact; it is the model.

**The article's model is slower than the naive one**, and this is not a defect.
It runs one task per partition, so its parallelism is capped by the number of
partitions assigned — three here, against a four-thread pool. The article says
this directly: "Since records from each partition are processed sequentially, a
low number of partitions can lead to underutilized CPU." Buying back ordering
costs you the difference between 29/s and 21/s. If you want more parallelism
than that, you need more partitions, not more threads.

---

## How the article's model works

The poll loop does three things and never processes a record:

```kotlin
while (!stopped.get()) {
    val records = consumer.poll(Duration.ofMillis(100))
    handleFetchedRecords(records)   // group by partition, submit a task each, pause
    checkActiveTasks()              // collect offsets, resume finished partitions
    commitOffsets()                 // at most once every commit interval
}
```

Three mechanisms make it correct. Each one is switchable in this lab, because
the fastest way to understand what a mechanism is for is to watch what happens
without it.

### 1. `pause()` — one task per partition at a time

`executor.submit()` returns immediately, so by the time the next `poll()` runs
the task may not have started. Without intervention that poll returns more
records from the same partition, a second task starts on it, and per-partition
ordering is gone. So the partitions just handed to a task are paused, and
resumed once the task reports finished.

```shell
CONSUMER_LAB_PAUSE=false ./src/kafka/consumer-lab.sh run multi-threaded
```

```text
pause=true : maxPerPartition=1  outOfOrder=0
pause=false: maxPerPartition=4  outOfOrder=185
```

Removing one call turns the article's model into the naive one.

### 2. Offsets tracked by the task, committed by the poll thread

Auto commit is not an option here: it runs inside `poll()`, and `poll()` now
runs while records are still being processed, so it would acknowledge work that
has not happened. It is disabled unconditionally in this model — the
`CONSUMER_LAB_AUTO_COMMIT` switch deliberately does not reach it.

Instead each `Task` publishes the offset it has reached, the poll thread
collects those in `checkActiveTasks()`, and `commitOffsets()` sends them —
asynchronously, and at most once every five seconds, because committing on every
iteration of a loop that now spins freely would generate a great deal of
pointless traffic.

The published offset is **one past the last processed record**, not the last
processed offset. A committed offset says where to resume; confusing the two
replays exactly one record per partition per commit.

What that buys you shows up when the process dies with work in flight. `SIGKILL`
a consumer 14 seconds in, restart it, and compare what was processed against
what was in the topic:

```text
naive-pool      duplicates=0   stillPending=0   LOST=204
multi-threaded  duplicates=18  stillPending=60  LOST=0
```

The naive model committed the offsets of 204 records it never processed. Its consumer
lag is zero — the group believes it is finished — and nothing will ever read those
records again. The article's model repeated 18 records instead. That is what
at-least-once looks like: work is repeated, nothing is dropped.

Note that "not processed" and "lost" are different, and telling them apart needs
the consumer lag. `multi-threaded` had 60 records unprocessed at the end of the
run, and every one of them was still pending — uncommitted, and read on the next
run. Counting those as losses would be wrong.

### 3. `ConsumerRebalanceListener` — finish and commit before letting go

Since `poll()` now runs in parallel with processing, a rebalance can move a
partition to another consumer while a task is still working on it.
`onPartitionsRevoked` is called on the poll thread, so `commitSync()` is safe
there, and it runs in two steps for a reason:

```kotlin
// 1. Ask every task on a revoked partition to stop. Returns immediately, so they all
//    finish their current record in parallel rather than one after another.
for (partition in partitions) activeTasks.remove(partition)?.let { it.stop(); ... }

// 2. Only now wait. This blocks the poll thread, and waiting too long here is itself
//    a way to exceed max.poll.interval.ms.
stoppedTasks.forEach { (partition, task) -> ... task.waitForCompletion() ... }
```

Stopping means "after the record you are on", not "after the batch you were
given" — checked per record inside the task's loop. That is the difference
between a rebalance waiting for one record and waiting for a hundred.

```shell
CONSUMER_LAB_REBALANCE_LISTENER=false ./src/kafka/consumer-lab.sh run multi-threaded
```

A second instance joining mid-run, 300 records:

```text
rebalanceListener=true : duplicates=0    lost=0
rebalanceListener=false: duplicates=170  lost=0
```

Without the listener, in-flight work is neither stopped nor committed, so the
consumer that inherits the partitions restarts from the last periodic commit —
up to five seconds of work, redone. Nothing is lost either way; the listener is
about how much is repeated.

### The `Task` state machine

Three flags rather than one, because a task can be cancelled before the pool
ever picks it up — `submit()` only queues it, and a rebalance can revoke the
partition while it is still in that queue. `stop()` on a task that never started
must complete it immediately (with nothing to commit), or `waitForCompletion()`
waits forever and takes the poll thread with it.

`src/kafka/consumer-lab/src/test/kotlin/consumerlab/TaskTest.kt` covers the four
cases that are hard to trigger on purpose against a live broker: the off-by-one
on the committed offset, cancellation before start, cancellation mid-batch, and
`stop()` after completion.

> One deliberate difference from the article's listing: its `run()` returns from
> inside the `startStopLock` without releasing it. In the article's flow
> `stop()` is called at most once per task so nothing deadlocks, but it is not a
> property worth depending on. This implementation releases in a `finally`.

---

## Handling processing failures

The article lists three options for a record that will not process: stop the consumer,
divert it to a dead letter queue, or retry until it succeeds. All three are available
here through `CONSUMER_LAB_ON_ERROR`.

Retry-until-success is the one the threading model decides. On the poll thread,
every retry is time not spent polling:

```text
                     evictions  processed in 45s
thread-per-consumer     4              5
multi-threaded          0             22
```

Half the records failing, retried every four seconds, against a ten-second
`max.poll.interval.ms`. The single-threaded consumer was thrown out of the group
four times and got through five records. The article's model was never evicted,
because the poll loop was never waiting on a retry.

This is the argument for the design that does not show up in a throughput
number: the multi-threaded model lets a record take as long as it takes.

---

## Running the exercises

```shell
./src/kafka/consumer-lab.sh topics                 # create input, processed, dlq
./src/kafka/consumer-lab.sh seed 300               # 300 records over 30 keys
./src/kafka/consumer-lab.sh run multi-threaded     # start it and follow the log
./src/kafka/consumer-lab.sh verify                 # duplicates and losses
./src/kafka/consumer-lab.sh lag                    # consumer lag
./src/kafka/consumer-lab.sh reset                  # wipe topics and offsets
```

`verify` reads the record this lab writes for every record it finishes, and reports:

```text
  in the input topic : 300
  processed (writes) : 471
  distinct records   : 300
  duplicates         : 171
  still pending (lag): 0
  LOST               : 0
```

To run against the demo's real traffic instead of seeded records, point the lab
at `orders`. Values are deserialized as byte arrays and never inspected, so the
protobuf payload is not a problem:

```shell
CONSUMER_LAB_TOPIC=orders ./src/kafka/consumer-lab.sh run multi-threaded
```

### Settings

| variable | default | what it does |
| --- | --- | --- |
| `CONSUMER_LAB_MODEL` | `multi-threaded` | `thread-per-consumer`, `naive-pool` or `multi-threaded` |
| `CONSUMER_LAB_THREADS` | CPU count | Size of the fixed pool |
| `CONSUMER_LAB_EXECUTOR` | `platform` | `platform` (the fixed pool) or `virtual` (a thread per task). The two pooled models only |
| `CONSUMER_LAB_PROCESSING_MS` | `100` | How long one record takes |
| `CONSUMER_LAB_PROCESSING_JITTER_MS` | `50` | Uniform jitter on top of it |
| `CONSUMER_LAB_MAX_POLL_RECORDS` | `100` | `max.poll.records` |
| `CONSUMER_LAB_MAX_POLL_INTERVAL_MS` | `300000` | `max.poll.interval.ms` |
| `CONSUMER_LAB_AUTO_COMMIT` | `true` | The two comparison models only; forced off in `multi-threaded` |
| `CONSUMER_LAB_COMMIT_INTERVAL_MS` | `5000` | The article's hard-coded five seconds, made a knob |
| `CONSUMER_LAB_PAUSE` | `true` | Remove `pause()`/`resume()` from the article's model |
| `CONSUMER_LAB_REBALANCE_LISTENER` | `true` | Remove the rebalance listener from it |
| `CONSUMER_LAB_FAIL_RATE` | `0` | Fraction of records whose processing throws |
| `CONSUMER_LAB_ON_ERROR` | `retry` | `retry`, `dlq` or `stop` |
| `CONSUMER_LAB_TRACK` | `true` | Write a record per processed record, so `verify` can count |
| `CONSUMER_LAB_STOP_AFTER` | `0` | Stop after this many records; `0` runs until stopped |

### Reading the report line

```text
model=multi-threaded processed=300 rate=20.8/s assigned=3 maxPerPartition=1 \
    outOfOrder=0 maxPollGapMs=104 sinceLastPollMs=58 rebalances=0
```

* **`maxPerPartition`** — most threads ever working on one partition at once. Anything
  above 1 means per-partition ordering is gone.
* **`outOfOrder`** — records that finished after a later record from their own
  partition. A watermark is reset whenever a partition is assigned, so records
  legitimately replayed after a rebalance are not counted here; those are what
  `rebalances` is for.
* **`maxPollGapMs`** — the worst gap between polls so far. It can only be
  updated by the poll that *ends* a gap, so a consumer currently stuck inside a
  slow batch still reports the small gap from before it.
* **`sinceLastPollMs`** — the gap still open, read live. This is the one that crosses
  `max.poll.interval.ms` in front of you, and the reason both are printed.

---

## Swapping in virtual threads — JDK 21 and 25

Two of the three models run on a thread pool, so "what happens if the pool goes
away" is a question this lab can answer. It is the right lab for it because the
work is blocking rather than CPU bound: `Processor.doWork` sleeps and then does
a synchronous producer send. A sleeping virtual thread releases its carrier, so
if threads were what was scarce, removing the limit shows.

`CONSUMER_LAB_EXECUTOR` switches it.

| value | workers | ceiling on records in flight |
| --- | --- | --- |
| `platform` (default) | a fixed pool of `CONSUMER_LAB_THREADS` | the pool size; the rest wait in its queue |
| `virtual` | one virtual thread per task, no pool and no queue | whatever the model allows. `CONSUMER_LAB_THREADS` stops meaning anything |

**The answer differs between the two models, and that is the point.**

* `naive-pool` submits one task **per record**, so the pool size is the ceiling.
  Without the pool a whole fetch can be in flight at once: `max.poll.records`
  defaults to 100, so work that took fifty waves of two threads takes one.
* The article's `multi-threaded` submits one task **per partition** and pauses
  that partition until it finishes. The ceiling is the partition count. Give it
  unlimited threads and three partitions still means three.

Virtual threads help only where threads were the scarce thing. Running both
models side by side is the exercise: one ceiling rises, the other does not move
at all, and finding out that threads were not the constraint is usually the more
valuable result.

```shell
./src/kafka/consumer-lab.sh topics
./src/kafka/consumer-lab.sh seed 300

# one model at a time
CONSUMER_LAB_EXECUTOR=virtual ./src/kafka/consumer-lab.sh run naive-pool

# both models on both executors, same records
./test/kafka-consumer-tests.sh executors
```

What the `executors` scenario asserts is **counted, not timed**. Throughput moves
around on a busy laptop; the number of records processed at once inside one
partition (`maxPerPartition`) does not. So `naive-pool` passes when that number
rises, and `multi-threaded` passes when it **stays at 1** with the executor
swapped under it. The rates are printed either way, and only checked in the
direction the mechanism predicts: not slower.

### Why two JDKs

```shell
COMPOSE="docker compose -f compose.yaml -f compose.full.yaml \
    -f compose.kafka-consumer.yaml"

$COMPOSE build consumer-lab                                        # JDK 21
$COMPOSE -f compose.kafka-consumer-jdk25.yaml build consumer-lab   # JDK 25
```

A virtual thread that **sleeps** is fine. One that blocks **inside a
`synchronized` block** is not: until JEP 491 in JDK 24 that pinned the carrier
thread for the duration, and the benefit disappears for exactly as long. The work
here ends in a synchronous producer send, and the Kafka producer has a path that
waits while holding a monitor, on the one where its buffer fills.

So **a null result on 21 cannot be read on its own.** It could mean the workload
does not benefit, or it could mean 21 pinned it. The same run on 25 separates
those two. To see the pinning directly on 21:

```shell
CONSUMER_LAB_EXECUTOR=virtual \
    JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75 -Djdk.tracePinnedThreads=full" \
    ./src/kafka/consumer-lab.sh run naive-pool
```

The image name differs on purpose (`-consumer-lab-jdk25`). With one tag for both,
building 25 overwrites 21, and the next run without the overlay reports that it
is on 21 while running 25.

### What is deliberately not written here yet

Every other table in this repository holds measured numbers. This section has
none, because it was written where there is no Docker, and a number that was not
run is not going in beside ones that were. The two commands above produce `rate`
and `maxPerPartition` for all four combinations; those readings belong here. Two
things worth watching while they run:

* **Memory.** Platform thread stacks live outside the heap, inside the
  container's 400M. Raise the partition count (`CONSUMER_LAB_PARTITIONS`) until
  the platform model wants dozens of them and the difference shows in
  `docker stats`.
* **The partition count.** The only condition under which virtual threads mean
  anything to the article's model is more partitions than threads. Nothing
  happening at three is the correct result, not a failed experiment.

## What to take away

The article's own summary, and nothing here contradicts it:

* Records from one partition must be processed by one thread at a time.
* Offsets are committed only after the records are processed.
* Rebalances have to be handled explicitly once processing leaves the poll thread.

Two things worth adding from having measured it:

* The article's model is **not the fastest** of the three. It is the fastest one
  that is still correct, and its ceiling is the partition count, not the pool
  size.
* The single-threaded model is not obsolete. It is correct by construction and
  needs no code for any of the above. Reach for the multi-threaded model when
  processing time is long or unpredictable enough that you cannot tune
  `max.poll.records` and `max.poll.interval.ms` into a shape that works — not
  before.

For an alternative approach that subdivides the unit of work below the
partition, the article points at the Confluent Parallel Consumer. That is not
implemented here.

## Where the code is

| path | what it is |
| --- | --- |
| `src/kafka/consumer-lab/src/main/kotlin/consumerlab/Task.kt` | The article's `Task`, with its start/stop/finish state machine |
| `.../MultiThreadedConsumer.kt` | The article's poll loop and rebalance listener |
| `.../ThreadPerConsumer.kt` | The single-threaded baseline |
| `.../NaivePoolConsumer.kt` | The approach the article rejects, kept so it can be measured |
| `.../Stats.kt` | The concurrency and ordering instrumentation |
| `.../Processor.kt` | The simulated work, and the three error-handling options |
| `src/kafka/consumer-lab.sh` | Runner: `topics`, `seed`, `run`, `verify`, `lag`, `reset` |
| `test/kafka-consumer-tests.sh` | The six experiments above, as assertions |
| `compose.kafka-consumer.yaml` | The opt-in overlay |
