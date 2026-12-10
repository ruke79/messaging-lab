<!-- Copyright The OpenTelemetry Authors -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Commits and offsets — chapter 4, made runnable

Chapter 4 explains what a consumer commits and how, and its claims are specific
enough to check rather than believe: the offset a commit stores is the *next*
one to read; automatic commits leave a window of processed-but-uncommitted
work, and can also commit work that never happened; `commitSync` blocks and
`commitAsync` does not; and a retried `commitAsync` can walk the group
backwards.

These are six scenarios in the consumer lab, beside the threading models. They
share the lab's image and overlay but nothing else: their own one-partition
topic, a fresh consumer group per run, and no contact with the demo's data.

```sh
$COMPOSE -f compose.kafka-consumer.yaml up -d
./src/kafka/consumer-lab.sh commits              # all six
./src/kafka/consumer-lab.sh commits backwards    # or one
make run-kafka-commits-lab                       # all six, from the Makefile
```

Every number below is copied from a run against a single broker.

**One partition, on purpose.** Offsets are per partition, so one of them is the
whole mechanism — and it makes the output legible, because an offset printed
here is also a record number.

## The six scenarios

| scenario | question it answers |
| --- | --- |
| `offset` | what number a commit actually stores |
| `autocommit` | how much finished work an automatic commit leaves uncommitted |
| `earlycommit` | how an automatic commit acknowledges work that never happened |
| `cost` | what `commitSync` costs the poll loop that `commitAsync` does not |
| `backwards` | why a failed `commitAsync` must not be retried |
| `specific` | committing mid-batch, and the `+1` that is easy to leave off |

### offset — a commit stores where to resume, not where you stopped

Ten records, read to the end, then `commitSync()`:

```text
  last record read           : offset 321
  consumer.position()        : 322
  consumer.committed()       : 322
  end of the partition       : 322
```

The commit stored **322**, one past the last record read. That is the whole
definition: a committed offset is a resume point, so it names the first record
the next consumer should be given rather than the last one the previous
consumer handled. `position()` agrees with it, because position is also "what
to fetch next".

It reads like a detail until you commit by hand, which the `specific` scenario
below is about, and at that point being one out is the difference between
reprocessing a record on every single restart and skipping one.

### autocommit — the window, measured

`enable.auto.commit` does not commit when a record is finished. It commits
inside `poll()`, at most once per `auto.commit.interval.ms`. Between two of
those ticks the application has finished records the group has no record of.

Eighty records at 100ms each, ten per poll, the default five-second interval,
and then the JVM is killed with `Runtime.halt()` — no shutdown hook, no final
commit, which is what a crash looks like to the coordinator:

```text
      1.1s  processed through   331   committed   322   at risk  10
      2.1s  processed through   341   committed   322   at risk  20
      3.1s  processed through   351   committed   322   at risk  30
      4.1s  processed through   361   committed   322   at risk  40
      5.1s  processed through   371   committed   322   at risk  50
      6.2s  processed through   381   committed   372   at risk  10
      7.2s  processed through   391   committed   372   at risk  20
      8.2s  processed through   401   committed   372   at risk  30
```

The "at risk" column is the window: it climbs to **50 records** over five
seconds, collapses to 10 when the interval fires, and climbs again. The next
consumer in the group confirms the bill:

```text
  processed before the crash : 80 records
  committed offset           : 372
  redelivered to the next    : 30 records
  of those, already processed: 30
```

**Thirty records processed twice**, and not by accident — that is exactly the
work finished since the last tick. Automatic commits are not wrong, they are a
*bound*: at most one interval of work is redone. Shorten the interval to shrink
the window, or commit yourself and close it.

### earlycommit — the failure that is not duplicates

The same mechanism has a second edge, and this is the one that loses data. The
commit inside `poll()` commits what the *previous* poll returned — not what the
application has finished with. Hand a batch to something asynchronous, poll
again, and the offsets move past work that has not happened.

Fifty records arrive, five are finished, the loop polls again:

```text
  first poll returned 50 records
  finished 5 of them, then polled again
  committed offset is now 452
```

```text
  processed before the crash : 5 records
  committed offset           : 452
  never processed, never to  : 45 records
    offsets 407, 408, 409 ...
```

**Forty-five records were committed without being processed.** No consumer in
this group will ever be given them, because as far as the group is concerned
they are done. Duplicates you can design around — make the work idempotent and
they stop mattering. Records that the group has marked finished and nobody did
are gone, and nothing anywhere reports it.

This is the shape the lab's `naive-pool` threading model has, which is why that
model exists: it is fast, it never misses a poll deadline, and it is wrong in
this exact way.

### cost — what the loop pays

```text
                                                            in commit   loop total
  commitSync each iteration                                   240.7ms      506.7ms
  commitAsync each iteration, commitSync once at the end       61.3ms      271.8ms
```

Two hundred iterations of poll-then-commit. The first column is the time the
loop spent *inside* the commit call, which is the part the application cannot
use for anything else: **241ms against 61ms**, a round trip every time against
none at all. The ratio comes out between four and five across runs, so the
scenario reports it and asserts only that it is a factor rather than a few
percent — pinning the number this run produced would make an honest rerun look
like a regression.

So the pattern the chapter recommends is the one the numbers point at:
`commitAsync` in the loop, where the next commit carries the offset forward
anyway, and a single `commitSync` at the end, where there is no next commit and
the last position has to be stored for certain.

> **The first version of this measurement was wrong**, and wrong in a way worth
> keeping. It timed two hundred `commitAsync()` calls back to back with no
> `poll()` between them and found them nearly as slow as `commitSync()` — true,
> and beside the point: with no poll to carry them, the requests queue on the
> coordinator connection and each call waits for the last. The chapter's claim
> is about a loop that polls. Timing anything else measures the harness.

### backwards — why you must not retry a failed async commit

A commit is not an acknowledgement that can be safely repeated. The broker
stores the last commit it is given — not the largest — so a late commit of an
older offset wins:

```text
  committed 533  -- the one whose callback will report failure
  committed 583 -- processing moved on meanwhile
  committed 533  -- the retry, sent because the callback said so

  committed offset now : 533
  the next consumer re-reads : 50 records
```

**The group went back fifty records.** That is the hazard behind the chapter's
rule, and it is why the recommended pattern has no retry in it: a failed
`commitAsync` needs no retry, because the next commit in the loop carries a
larger offset and supersedes it anyway.

> **The failure here is staged.** A commit cannot be made to fail on demand, so
> the scenario sends the three commits a naive retry would send, in the order it
> would send them. What is measured is the part that matters and is not obvious:
> that the broker accepts the stale one and the group moves backwards. The
> commits are synchronous so the order on the wire is not in question;
> asynchronous commits travel the same connection in the same order, which is
> exactly why a retry arrives last.

### specific — committing mid-batch, and the +1

`commitSync(Map)` commits a chosen offset, which is what you need when a batch
is large enough that redoing all of it hurts. The map value is a resume point,
so it is always the record's offset **plus one** — and leaving that off is a
one-character bug with a permanent symptom:

```text
  processed through 120, committed offset + 1 -> next consumer starts at 121
  processed through 140, committed offset     -> next consumer starts at 140
```

Committing the record's own offset hands the last processed record to the next
consumer again. Not once — on every restart, forever, because the commit says
"resume at 140" and 140 has already been done.

## What this does not cover

The chapter's commit material is here; its rebalance material is next door.
`ConsumerRebalanceListener` — committing on revocation so a partition changing
hands does not replay — is the `multi-threaded` model in
[MULTI-THREADED-CONSUMER.md](MULTI-THREADED-CONSUMER.md), and rebalance timing
is `test/kafka-rebalance/run-rebalance-test.sh`.

`__consumer_offsets` itself is not opened here either. It is a compacted topic
keyed by group, topic and partition, and
[README.md](README.md#operating-the-topics) has the `kafka-console-consumer.sh`
invocation that dumps it with the right formatter if you want to see the
records a commit actually writes.

## Settings

| variable | default | what it changes |
| --- | --- | --- |
| `CONSUMER_LAB_COMMITS_TOPIC` | `consumer-lab.commits` | the scenarios' own topic — one partition |
| `CONSUMER_LAB_COMMITS_INTERVAL_MS` | `5000` | `auto.commit.interval.ms` for `autocommit`; the window scales with it |
| `CONSUMER_LAB_COMMITS_RECORDS` | `80` | records seeded for `autocommit` and `earlycommit` |
| `CONSUMER_LAB_COMMITS_WORK_MS` | `100` | how long one record takes to process |
| `CONSUMER_LAB_COMMITS_BATCHES` | `200` | poll-then-commit iterations timed by `cost` |
| `CONSUMER_LAB_COMMITS_RUN` | per run | ties a scenario's crash phase to its check phase |

Two scenarios need a consumer that dies without tidying up, because a clean
`close()` commits and there would be nothing to see. They get one —
`Runtime.halt()`, which ends the JVM with no shutdown hooks — and so they run as
two container passes, `crash` then `check`. `consumer-lab.sh` runs both; the
check phase finds what the crashed phase managed to finish by reading the
records it wrote to `consumer-lab.processed` before it died.

Each run makes its own consumer groups, so reruns never read a previous run's
numbers. They do accumulate on the broker; `./src/kafka/consumer-lab.sh reset`
deletes them along with the topics.
