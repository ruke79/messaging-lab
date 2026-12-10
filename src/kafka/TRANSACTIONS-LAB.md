<!-- Copyright The OpenTelemetry Authors -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Transactions lab — chapter 8, made runnable

Chapter 8 of *Kafka: The Definitive Guide* is the one chapter the demo could not
demonstrate. Its conclusion is that the demo should **not** use transactions —
both consumers have side effects outside Kafka, which is the shape transactions
do not cover — and that conclusion left the chapter's actual guarantees with
nowhere to be seen. `PARAMETER-MAP-TESTS.md` said as much: verifying zombie
fencing or abort visibility would need a small program running two producers
under one `transactional.id`.

This lab is that program. It touches nothing the demo owns: its own topics
(`tx-lab.*`), its own `transactional.id`, its own consumer group.

```sh
./src/kafka/transactions-lab.sh build     # after any change to the lab's Kotlin
./src/kafka/transactions-lab.sh topics
./src/kafka/transactions-lab.sh run       # all nine scenarios
./src/kafka/transactions-lab.sh run fencing
```

Every number and message below is copied from a run against a single broker.

## The nine scenarios

| scenario | question it answers |
| --- | --- |
| `fencing` | what happens when a producer everyone thought was dead comes back |
| `abort` | what an aborted transaction leaves behind, and who can see it |
| `open` | what an *unfinished* transaction does to the people reading |
| `timeout` | who resolves a transaction when the producer never does |
| `atomic` | can a write to two topics land half-way |
| `eos` | can output and consumer progress be made one atomic fact |
| `idempotence` | which duplicates `enable.idempotence` does **not** remove |
| `perf` | what a transaction costs, on the writing side and the reading side |
| `sideeffects` | what an abort cannot reach, and who reads rolled-back records |

### fencing — the zombie is told, not just beaten

Two producers deliberately share one `transactional.id`. The first opens a
transaction and sends. The second then calls `initTransactions()` with the same
id, which bumps the producer epoch the broker stores against it. The first tries
to commit:

```text
original : began a transaction and sent one record (not committed)
zombie   : called initTransactions() with the same id -- epoch bumped

original : commitTransaction() -> ProducerFencedException
           "There is a newer producer with the same transactionalId which fences the current one."
zombie   : committed its own transaction

committed records on tx-lab.a: 1
  written-by-the-zombie
```

The old producer does not merely lose a race — it is **told**, at commit time,
by an exception the application can act on. Without a `transactional.id` both
incarnations write and the output is silently duplicated; this is the mechanism
that makes a restarted producer safe.

### abort — an abort marks records, it does not erase them

Five records are written inside a transaction, flushed, and the transaction aborted.
Five more are written and committed. Then the same topic is read twice:

```text
  isolation.level      aborted records seen   committed records seen
  -----------------    --------------------   ----------------------
  read_committed       0                      5
  read_uncommitted     5                      5
```

The aborted records are still in the log — `read_uncommitted` returns all five
of them. `read_committed` skips exactly those and keeps every committed one. So
the abort changed what may be **read**, not what was **written**, and
`isolation.level` alone decides which you get. This is what the demo's
`read_committed` consumers buy: they cannot act on a write that was never
committed.

> The lab calls `flush()` before aborting, and that detail matters. `send()`
> only buffers, and `abortTransaction()` discards whatever is still in the
> accumulator — so without the flush the records never reach the broker and
> `read_uncommitted` finds nothing, which looks like the opposite result. The
> first run of this scenario reported `0` for both levels for exactly that
> reason.

### open — an unfinished transaction stops readers, not just a rolled-back one

`abort` answers what happens to writes that were rolled back. This answers the question
before it: what a reader sees while the outcome is still unknown. Five records are
written inside a transaction and flushed, and then nothing else happens.

```text
  while the transaction is open:
    read_uncommitted sees : 5
    read_committed sees   : 0
  after the commit:
    read_committed sees   : 5
```

The records were on the broker the entire time — flushed, replicated,
acknowledged. `read_committed` was not being protected from *bad* data; it was
being held at the **last stable offset**, the offset of the first record of a
transaction still in flight. Everything past it is invisible, including
committed records written later by anyone else on that partition.

That is the true cost of `read_committed`, and it is latency rather than
correctness: a slow transaction stalls every `read_committed` consumer on the
partition even when it goes on to commit perfectly.

### timeout — the stall is bounded, by the coordinator

If an open transaction blocks readers, a producer that crashes mid-transaction
would block them forever. It does not, because `transaction.timeout.ms` is a
promise about how long the producer may take, and the coordinator enforces it.

This scenario writes four records, flushes, and then abandons the transaction —
no commit, no abort, and deliberately no `close()`, since closing would abort it
cleanly and prove nothing.

```text
  straight away: read_committed 0, read_uncommitted 4
  the coordinator aborted it after about 12s
  finally: read_committed 0, read_uncommitted 4
```

Measured at 12s and 18s on two runs with `transaction.timeout.ms=10000`. The
overshoot is expected: the coordinator sweeps for expired transactions on an
interval rather than watching each one, so the abort lands between the timeout
and the timeout plus one sweep. The rolled-back records never become visible to
`read_committed` — what moved was the last stable offset, not the count.

### atomic — both topics, or neither

One transaction writes a record to each of two topics and commits. A second does
the same and aborts.

```text
  read_committed sees
    tx-lab.a: committed=1  aborted=0
    tx-lab.b: committed=1  aborted=0
```

This is the guarantee idempotence cannot give. An idempotent producer removes
duplicates from its own retries, but each partition is still a separate write:
crash between the two sends and the first landed while the second did not, a
state no reader of either topic can detect. A partial outcome would show here as
a `1` beside a `0`.

### eos — output and offset committed together

The consume-process-produce shape: read from an input topic, derive something,
write it to an output topic. The risk is between the write and the offset commit
— commit first and a crash loses the record, write first and a crash duplicates
the output. `sendOffsetsToTransaction()` puts the consumer's offsets **into the
same transaction** as the output, so the commit does both or neither.

The scenario processes six records, abandons the transaction after producing, then
retries:

```text
attempt 1: produce the output, then abandon before committing
           processed 6 records, transaction aborted
attempt 2: the same work again, committed this time
           processed 6 records, transaction committed

  output records visible to read_committed : 6
  distinct among them                      : 6
  duplicates                               : 0
```

The abandoned attempt left nothing: its output was never committed, so its
offsets never advanced, so the retry re-read the same records and produced each
result once.

### idempotence — what it does not deduplicate

`enable.idempotence=true` is cheap enough to leave on unconditionally, which
makes it easy to read as "Kafka will not store the same message twice". It does
not mean that. The producer numbers each batch per partition, and the broker
drops a batch whose sequence number it has already seen — which covers **the
producer's own retry of a send it already made**, and nothing else.

Two duplicates fall outside it, and both are on chapter 8's list of what
exactly-once does not cover:

```text
  records on the topic for a) : 2     # one producer, send() called twice
  records on the topic for b) : 2     # two producer instances, same record once each
```

Two calls are two messages with two sequence numbers, and Kafka has no way to
know they mean the same thing. A restart is worse: the new instance gets a new
producer id, so its sequence numbers start over and match nothing the broker
remembers.

A stable `transactional.id` is what survives a restart, which is the difference
between the idempotent producer and everything else in this lab — the `fencing`
scenario is the other half of that story.

### perf — the price, on both sides of the log

The chapter's performance section makes two claims that are stated as
numbers, so they can be checked as numbers: the producer pays **per
transaction** rather than per message, and the consumer pays in **latency**
rather than throughput.

The producer half sends the same 2,000 records at four transaction sizes and
compares against a non-transactional producer that is identical in every
other respect — `acks=all`, idempotent, same timeouts, same topic:

```text
  messages per transaction   transactions     elapsed   records/sec   vs base   cost per transaction
  ------------------------   ------------   ---------   -----------   -------   --------------------
  baseline, no transaction             --        5.5ms        362624        --   --
  1                                  2000     6207.7ms           322      0.1%   3.1ms
  10                                  200      551.7ms          3625      1.0%   2.7ms
  100                                  20       26.7ms         74770       21%   1.1ms
  1000                                  2        7.4ms        270507       75%   0.9ms
```

The last column is the finding: **around a millisecond or three, whatever is
inside the transaction.** The same 2,000 records pay it two thousand times at
one message per transaction and twice at a thousand — a thousandfold
difference in overhead for identical data, decided by nothing except where
the application draws the boundary. Transactions are not expensive; *short*
transactions are.

> **Getting this to mean anything took three attempts, and the first two
> were wrong.** The first version had no warm-up and measured the baseline
> first, which reported the 1000-per-transaction row at **sixteen times** the
> non-transactional rate — a measurement of connection setup and JIT, not of
> Kafka. The second added warm-up and still showed 142%, because at 2,000
> records the fast rows finish in single-digit milliseconds, where the
> run-to-run spread is larger than the thing being measured. What the table
> does now: every row is warmed with 200 records of its own, the baseline is
> measured **last** so leftover warming counts against the transactional
> rows, each row is repeated until it has had a second of the clock and
> reported at its fastest pass, and a row landing within a third of the
> baseline is printed as `~same` and `under the noise floor` rather than
> being divided into a confident-looking number. A transactional row "faster
> than no transaction" is not a finding, it is a reading of the noise.

The consumer half has two parts, and only one of them costs anything:

```text
== what it costs to read back ==
  read_uncommitted   37000 records in   612ms
  read_committed     37000 records in   640ms

== what an open transaction costs everyone else ==
  read_uncommitted saw B's committed record after    12ms
  read_committed  saw the same record after      3525ms
```

Reading the whole topic at `read_committed` — walking a commit marker per
transaction, filtering aborted batches — is inside the noise. The second
measurement is the real one, and it is worth being precise about what is
delayed: producer A opens a transaction on partition 0 and stops. Producer B,
a different producer, writes **one record after it and commits
immediately**. B's record is committed, replicated and durable from that
instant — and unreadable at `read_committed` for 3.5 seconds, because it sits
behind A's open transaction in the partition, past the last stable offset.

**A slow transaction delays consumers that have nothing to do with it.** That
is why `transaction.timeout.ms` is a promise to the readers of the partition
as much as to the coordinator, and it is the cost that `open` and `timeout`
are the qualitative half of.

### sideeffects — the edge of the guarantee

Chapter 8 lists five things transactions do not solve. Two of them are things
a transaction does, so a test can watch it fail to do them. The scenario
performs an external effect — a file write standing in for the email, the API
call, the row in another system — inside a transaction, alongside the Kafka
records, and then aborts:

```text
  Kafka records visible at read_committed : 0
  external effects still standing         : 5
```

The abort rolled back the half of the work that was Kafka's and left the
other half done. A transaction is a statement about a log, not about the
world, so an effect outside it has to be idempotent, deferred until after the
commit, or reversible by hand.

Then the same rolled-back records, read by someone who did not choose an
isolation level:

```text
  a consumer at read_committed   acted on 0 of them
  a consumer at read_uncommitted acted on 5 of them
```

`read_uncommitted` is the **default**, so a downstream consumer gets the
rolled-back records unless somebody decided otherwise. The write side using
transactions guarantees the read side nothing; `isolation.level` is where the
guarantee is collected.

The remaining three — Kafka to a database, database to Kafka to a database,
cluster to cluster — the scenario names rather than stages. They are not
behaviours to catch in the act but the absence of a capability: there is no
API that would enrol Postgres in a Kafka transaction, so there is no call to
make and watch fail, and staging a fake version would be a test of the fake.
What it prints instead is what each one is answered with — offsets stored
beside the data, the outbox pattern, chapter 10 — and which demo service has
that shape.

> The file is a substitution and the doc had better say so. The point
> survives it: the file is outside Kafka, the abort cannot reach it, and it
> is still there to be counted afterwards. What a file cannot show is the
> *cost* of an irreversible side effect, which is a property of what was on
> the other end, not of the mechanism.

## Why the demo still does not use this

The `eos` scenario holds because both sides of the work are Kafka. The demo's consumers
are not that shape, which is the chapter's own point:

* `accounting` reads Kafka and writes **Postgres**. There is no way to commit
  rows to a database and offsets to Kafka in one transaction — the chapter's
  advice is to keep the offsets in the database beside the data, or accept
  at-least-once and make the write idempotent.
* `fraud-detection` counts and emits **telemetry**. Side effects outside Kafka
  are the first thing exactly-once does not cover: aborting a transaction does
  not un-send anything.
* `checkout` writes an order to Kafka **and** to its own state — the
  update-a-database-and-publish problem, answered by the outbox pattern rather
  than by transactions.

So `read_committed` on the consumers is the part of chapter 8 that applies, and
this lab is where the rest of it can be watched without pretending the demo
needs it.

## Running it

The lab needs only a broker. Against the secure overlay it takes the same three
variables as every other lab:

```sh
export KAFKA_SASL_MECHANISM=PLAIN KAFKA_SASL_USERNAME=admin KAFKA_SASL_PASSWORD=admin-secret
./src/kafka/transactions-lab.sh run
```

> **Clear those again before going back to a plaintext broker.** Left in the
> shell they make the lab authenticate to a broker with SASL switched off, which
> fails as `enabled mechanisms are []` -- an error that never mentions the
> environment. The lab scripts now say so up front when the variable is set.
>
> ```sh
> unset KAFKA_SASL_MECHANISM KAFKA_SASL_USERNAME KAFKA_SASL_PASSWORD
> ```

Every record carries a tag unique to its run, and each scenario counts only its
own, so a rerun on topics that still hold earlier output is safe. Reset is
housekeeping rather than a correctness requirement:

```sh
./src/kafka/transactions-lab.sh reset
```

The one exception is `perf`'s read-back row, which times a read of the
**whole** topic and so includes whatever earlier runs left on it. Reset
before comparing that number across runs. The rest of `perf` is unaffected:
the write rows time their own sends, and the latency measurement seeks from
an offset it captured first.

| variable | default | what it changes |
| --- | --- | --- |
| `TX_LAB_PERF_RECORDS` | `2000` | records per row. Larger lifts the noise floor, and makes the one-message-per-transaction row correspondingly slower |
| `TX_LAB_PERF_SIZES` | `1,10,100,1000` | the transaction sizes the table has rows for |
| `TX_LAB_PERF_HOLD_MS` | `3000` | how long the open transaction is held while a `read_committed` consumer waits behind it |
| `TX_LAB_SIDE_EFFECT_LOG` | `/tmp/tx-lab-side-effects.log` | where `sideeffects` performs its effect outside Kafka |

To see for yourself that aborted records really are on disk, peek at
`read_uncommitted`, which is what the `peek` subcommand uses:

```sh
./src/kafka/transactions-lab.sh peek tx-lab.b
```

On the three-broker cluster, name the overlay so its brokers are not reported as
orphans, and raise the replication factor:

```sh
TX_LAB_REPLICATION_FACTOR=3 EXTRA_COMPOSE_FILES="-f compose.kafka-cluster.yaml" \
  ./src/kafka/transactions-lab.sh topics
```
