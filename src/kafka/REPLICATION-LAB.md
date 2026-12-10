<!-- Copyright The OpenTelemetry Authors -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Replication lab — how many replicas does this topic need?

Chapter 7 answers the replication-factor question with a rule of thumb — three,
usually — and the more useful half of the answer is *why*, which is a table
nobody writes down: for each `replication.factor` and `min.insync.replicas`
pair, what still works when one broker is gone, and when two are.

This lab produces that table by doing it. It is a Spring Boot application
(Gradle, Java 17, Spring Kafka) that writes and reads every combination while
the runner script stops brokers around it, on its own `repl-lab.*` topics.

```sh
make start-kafka-brokers                       # three brokers, nothing else
./src/kafka/replication-lab.sh build
./src/kafka/replication-lab.sh matrix          # the whole table
./src/kafka/replication-lab.sh durability      # why replicas, not fsync
./src/kafka/replication-lab.sh phase 1         # one phase, one broker down
./src/kafka/replication-lab.sh summary         # reprint the last table
./src/kafka/replication-lab.sh reset           # delete the lab's topics and state
```

The lab never stops a broker itself; `replication-lab.sh` does, and restarts
them on the way out even if interrupted.

## The table

Measured on three brokers, six partitions per topic, 30 records per phase,
`acks=all`, idempotent producer, `unclean.leader.election.enable=false`:

| topic settings | 0 brokers down | 1 broker down | 2 brokers down |
| --- | --- | --- | --- |
| **RF=1 minISR=1** | writes OK | **partial 20/30**, 9 unreadable | **partial 8/30**, 27 unreadable |
| **RF=2 minISR=1** | writes OK | writes OK | **partial 22/30**, 23 unreadable |
| **RF=2 minISR=2** | writes OK | **partial 8/30** | **refused**, 4 unreadable |
| **RF=3 minISR=1** | writes OK | writes OK | **writes OK** |
| **RF=3 minISR=2** | writes OK | **writes OK** | refused |
| **RF=3 minISR=3** | writes OK | **refused** | refused |

```text
PASS  RF=1 loses something the moment any broker goes: its partitions have nowhere else to be
PASS  RF=2 with minISR=2 degrades on one failure: every partition that had a replica there stops taking writes
PASS  RF=3 with minISR=2 rides out one failure with no degradation at all
PASS  RF=3 with minISR=3 has no headroom: one failure and every partition refuses writes
```

**RF=3 with minISR=2 is the only row that survives a broker with no degradation
at all.** That is chapter 7's rule of thumb, once the table is in front of you —
and the rest of the table is why each alternative is worse:

- **RF=1** is not a durability setting, it is the absence of one. Every broker
  failure takes its partitions with it.
- **RF=2 minISR=1** looks fine until the second failure, and it acknowledges
  writes that exist in one copy — the copy you are one failure away from losing.
- **RF=2 minISR=2** is durable and fragile at once: it never acknowledges a
  write it cannot repeat, and it stops accepting writes on the first failure.
- **RF=3 minISR=1** tolerates two failures *for writes*, but like RF=2 minISR=1
  it will acknowledge into a single copy while degraded.
- **RF=3 minISR=3** has the same durability as minISR=2 and none of the
  availability: `minISR = RF` means no headroom, by construction.

### two things the table says that are easy to get wrong

**"Partial", not "refused", is the usual shape of a failure.** With six
partitions across three brokers, losing one broker does not stop a topic — it
stops the partitions that had a replica there. RF=2 minISR=2 went to 8 of 30
writes, not 0 of 30. Only RF=3 topics refuse *everything* on one failure,
because on a three-broker cluster every RF=3 partition has a replica on every
broker. The first version of this lab asserted "refused" for RF=2 minISR=2 and
failed against a completely correct run.

**"Unreadable" is not "lost".** The brokers here are stopped, not destroyed, so
records whose replicas are all on stopped brokers come back when they do. The
column counts what a consumer cannot read *at that moment*. Real loss needs the
disk to never return — which is exactly the event a replication factor above one
is insurance against, but it is a different sentence, and conflating them
overstates what this test shows.

## Why replicas and not fsync on the leader

Chapter 7 keeps making a point that sounds alarming until you follow it:

> Kafka will acknowledge messages that were not persisted to disk, relying on
> the number of replicas that received the message ... Kafka will flush messages
> to disk when rotating segments (1 GB by default) and before restarts but
> otherwise will rely on the Linux page cache ... The idea behind this is that
> three machines each with a copy of the data in a separate rack or availability
> zone is safer than writing messages to disk on the leader.

That is three claims, and `./src/kafka/replication-lab.sh durability` checks each
one in turn.

### the acknowledgement really does not mean the disk has it

Read back from the broker rather than assumed:

```text
broker 1  log.flush.interval.messages = 9223372036854775807
          log.flush.interval.ms       = null
          log.segment.bytes           = 1073741824
          broker.rack                 = zone-a
PASS  nothing forces a flush by message count: the default is Long.MAX_VALUE, which is never
PASS  and nothing forces one on a timer either: log.flush.interval.ms is unset
```

`9223372036854775807` is `Long.MAX_VALUE`. It is not a large number of messages,
it is *never* — and the time-based setting is not set at all. So an acknowledged
record is in the page cache of every in-sync replica and on nobody's disk in
particular, until a segment rotates at 1 GiB, the broker shuts down cleanly, or
Linux gets round to it.

### killing the process loses nothing

The lab writes 30 acknowledged records to an RF=3 topic and an RF=1 topic, then
the runner `SIGKILL`s the RF=3 leader — no shutdown hook, no flush, no chance to
write anything:

```text
== after SIGKILL of the leader: the process died, its disk did not ==
  repl-lab.durable-rf3     acked 30   readable now 30
  repl-lab.durable-rf1     acked 30   readable now 30
PASS  RF=3: every acknowledged record is still readable (30/30)
PASS  RF=1: still readable too (30/30) -- the process died, its disk did not
```

Even the **RF=1** topic survived, which is the part worth sitting with. The page
cache belongs to the kernel, not to the process, so a broker dying — however
violently — does not lose unflushed writes. Losing them needs the *kernel* to
go: a power cut, a kernel panic, the instance disappearing. That is why "not
fsynced" is a much weaker statement than it first sounds.

### destroying the copy is what actually costs you

Then the runner deletes one broker's partition directories out from under it and
restarts it — which is what losing that machine's disk looks like to everyone
else:

```text
== after destroying broker 3's copy: RF=3 had two more, RF=1 had none ==
  repl-lab.durable-rf3     acked 30   readable now 30
  repl-lab.durable-rf1     acked 30   readable now 20
PASS  RF=3: every acknowledged record is still readable (30/30)
PASS  RF=1: 10 of 30 acknowledged records are gone for good -- the partitions
      that lived on that broker had no second copy
```

**RF=3 lost nothing; RF=1 lost exactly the partitions that machine was holding.**
Ten of thirty, not thirty of thirty, because the topic's six partitions are
spread over three brokers and only one broker's worth was destroyed — the loss
is proportional to how much of the topic lived there.

That pair is the chapter's argument, end to end. An fsync on the leader would
not have saved the RF=1 records, because the disk they were fsynced to is the
disk that was destroyed. Two more machines would have, and did.

> **What this does not prove.** These brokers share a kernel and a physical
> host, so the one failure that *would* expose unflushed writes — losing the
> kernel with the page cache in it — is exactly the one a single machine cannot
> stage. The rack placement is likewise nominal: `broker.rack` is set to
> `zone-a/b/c` and the replicas are spread accordingly, but they are containers
> on one box. The test shows the mechanism and the arithmetic; the separation is
> a property of where you actually run it.

## Choosing, in practice

The table answers availability and durability. The other two inputs to the
decision are not in it and are worth stating:

| input | how it scales | where to see it |
| --- | --- | --- |
| disk | linearly with RF — RF=3 is three copies of everything | `./src/kafka/kafka-admin.sh` and `kafka-log-dirs.sh` |
| inter-broker traffic | each additional replica fetches the whole partition | `test/kafka-bench/run-bench.sh` on the chaos branch |
| write latency | `acks=all` waits for the in-sync set, so a slow replica is felt | the `acks` rows in `PARAMETER-MAP-TESTS.md` |

And the setting that is not a number: with
`unclean.leader.election.enable=false` — which this lab sets, and the demo's
brokers set — a partition with no in-sync replica stays offline rather than
electing one that is behind. Turning it on converts "refused" cells into
"accepted, and some acknowledged records are gone". That is the trade the table
cannot show you, because it is a choice about which failure you prefer.

## How it runs

Three phases, one process each, told by `REPLICATION_LAB_BROKERS_DOWN` how many
brokers the script has stopped. Every phase appends its rows to a shared file so
the last one can print the matrix; the runner stops the *last* brokers first,
because broker 1 is the bootstrap address and stopping it would measure the
client losing its entry point rather than a topic losing a replica.

Writes use `acks=all` deliberately. With `acks=1` the whole exercise is
meaningless: the leader acknowledges on its own, regardless of how many replicas
exist or how many are in sync, and every row of the table would read "writes
OK".

| variable | default | what it changes |
| --- | --- | --- |
| `REPLICATION_LAB_PARTITIONS` | `6` | partitions per topic — see the note on "partial" above |
| `REPLICATION_LAB_RECORDS` | `30` | records attempted per phase |
| `REPLICATION_LAB_WRITE_TIMEOUT_MS` | `15000` | how long a refused write takes to come back |
| `REPLICATION_LAB_PREFIX` | `repl-lab.` | the lab's topic namespace |
| `REPLICATION_LAB_STATE_DIR` | `./.replication-lab` | where phases accumulate results |
