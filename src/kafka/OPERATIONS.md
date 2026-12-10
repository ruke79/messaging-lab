<!-- Copyright The OpenTelemetry Authors -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Operations — what to do when the cluster breaks

Kafka failures do not sort by how alarming they look. They sort by **whether a
clock is running**, and there are only two clocks:

| Clock | What it is | What runs out |
| --- | --- | --- |
| availability | producers are blocked, or a partition has no leader | the callers' patience, and their retry buffers |
| retention | records will be deleted before anyone reads them | the data itself, silently, on schedule |

Everything else is degradation. Degradation can wait for a calm moment, and
waiting is usually the better move, because most ways to "fix" a degraded Kafka
faster trade durability for it. Deciding which of the three a symptom is —
availability, retention, degradation — is most of the job, and it happens in the
first two minutes.

## Step zero: capture, before you change anything

Not diligence — the evidence is genuinely perishable, and in this tree it is
perishable faster than usual.

| What | Gone when | Why |
| --- | --- | --- |
| broker logs | within minutes of a restart loop | `compose.full.yaml` logs the broker to json-file with `max-size: 5m`, `max-file: 2` — about 10 MB in all, and a crash loop writes that in a hurry |
| the cgroup OOM kill | at once; it is never in `docker inspect` | when the kernel's victim is not PID 1, `docker inspect` reports `OOMKilled=false`. The kill is only in `dmesg`, as `oom-kill:constraint=CONSTRAINT_MEMCG` |
| a consumer group's member list | on the next rebalance | member ids, hosts and the partition assignment exist only while the members are alive, and the assignment is often the whole explanation |
| the broker's log directory | on `--force-recreate` | unless `compose.kafka-data.yaml` gave it a named volume, the broker's data lives in the container filesystem. The usual reflex destroys it |
| in-flight state (quorum lag, ISR membership) | on restart | `--status` and `--replication` describe a moment, not a history |

So, from the repository root, first:

```shell
mkdir -p incident && cd incident

docker logs kafka > broker.log 2>&1                 # before any restart
docker ps -a --format '{{.Names}}\t{{.Status}}\t{{.Ports}}' > containers.txt
dmesg | tail -300 > dmesg.txt                       # the cgroup OOM lives only here
docker stats --no-stream > stats.txt

cd .. && for c in unhealthy groups lag topics; do
    ./src/kafka/kafka-admin.sh "$c" > "incident/$c.txt" 2>&1
done
```

`kafka-admin.sh` runs each tool in a throwaway container on the broker's
network, so it costs the broker nothing but a client connection. Prefer it to
`docker exec kafka ...` while an incident is on: `docker exec` starts a second
JVM **inside the broker's own memory cgroup**, and a broker already near its
limit is exactly where that matters.

## Step one: the three questions, in this order

`./src/kafka/kafka-admin.sh unhealthy` asks all three and usually answers
"nothing" to all three, which is the point of running it first.

| Answer | What is true | Clock |
| --- | --- | --- |
| **no leader** (`--unavailable-partitions`) | that partition is neither readable nor writable | availability, running |
| **at min ISR** (`--at-min-isr-partitions`) | writes still work; one more failure stops them | none yet — but no margin |
| **under replicated** (`--under-replicated-partitions`) | serving normally, replicas catching up | none |

Two more the tool does not answer, and both decide what you do next:

```shell
# Is there a controller quorum? Without one there are no leader elections and no
# metadata changes -- but existing leaders keep serving, so from the outside the
# cluster looks healthy right up to the moment it needs to elect something.
docker exec kafka /opt/kafka/bin/kafka-metadata-quorum.sh \
    --bootstrap-server kafka:9092 describe --status

# How much disk is left, against how much retention is holding?
docker exec kafka /opt/kafka/bin/kafka-log-dirs.sh \
    --bootstrap-server kafka:9092 --describe | tail -1
```

On the multi-node stack the first thing to run is not either of these:

```shell
./src/kafka/multinode.sh check      # settings, cluster id, bind address, SAN, reachability
./src/kafka/multinode.sh status     # brokers answering, quorum, under-replicated
```

## Step two: fast or slow

### Needs a decision in minutes

| Symptom | What is broken now | First move |
| --- | --- | --- |
| a partition with no leader | that partition is down for everyone | find out whether its replicas are *down* or *out of sync*. Down: start one. Out of sync: see the unclean-election row below, and think before you reach for it |
| partitions below `min.insync.replicas` | `acks=all` producers get `NOT_ENOUGH_REPLICAS`, block, then throw. Reads still work | restore a replica. Lowering minISR also unblocks it, and costs durability for everything written until you put it back |
| controller quorum lost (2 of 3 voters gone) | no elections, no topic changes; a later broker failure cannot be recovered from | bring a voter back. Do not re-bootstrap the cluster id — that is a new cluster, not a repair |
| a log directory offline, or disk full | that broker's partitions go offline, often while the process stays up and healthy-looking | free space by **lowering retention and letting Kafka delete**, never by removing segment files by hand |
| lag approaching `retention.ms` | records will be deleted unread. Nothing on a broker dashboard is red | stop the deletion clock first: raise retention on that topic, then fix the consumer. The order matters and is not reversible the other way round |
| a certificate expired (multi-node) | every client at once, reported as a handshake failure rather than an expiry | `multinode-certs.sh` for the affected node, then restart that broker. Check the others' expiry in the same pass |
| `unclean.leader.election.enable=true` and a leader just died | an out-of-sync replica may already have been promoted, truncating committed records | stop writing to that topic, then establish what was lost before anything else |
| a broker in a restart loop | the cluster is one broker short *and* the loop is overwriting your logs | capture the logs, then stop the container. A stopped broker is easier to reason about than a flapping one |

### Can wait for a calm moment

| Symptom | Why it can wait | When to do it |
| --- | --- | --- |
| one broker down, RF=3 and minISR=2 | still serving, still durable — this is the configuration doing its job | next working hour |
| under-replicated but above minISR | replication is catching up; interrupting it makes it longer | watch it reach zero |
| leadership all on one broker after a restart | throughput is lopsided, correctness is not affected | `kafka-admin.sh leaders` off-peak |
| partition skew / a hot key | one partition is slow, the rest are fine | needs a plan (`reassign`, or a key change), not a night |
| consumer lag that is bounded and draining | arithmetic, not an incident — as long as it stays well inside retention | watch the trend, not the number |
| disk trending up, weeks of headroom | a capacity decision | before it is a fast failure |
| rebalance churn (`max.poll.interval.ms` too tight) | the group recovers each time; throughput suffers | a config change, tested |
| a reassignment running slowly | that is the throttle working as intended | let it finish; `reassign` again reports progress |

## Step three: the moves you do not get back

| Move | What it costs | The safer order |
| --- | --- | --- |
| `unclean.leader.election.enable=true` | promotes a replica that is behind; committed records are truncated away. It trades *unavailable* for *silently wrong* | a person decides and records the decision. Never as a reflex at 3am |
| lowering `min.insync.replicas` | every record written while it is lowered was acknowledged on fewer copies. The setting is reversible; the exposure window is not | note the time you lowered it and the time you raised it. Those two timestamps are the blast radius |
| resetting a group's offsets | the old position is gone | `kafka-admin.sh offsets-save <group> <file>` first. It refuses an active group, so the rollback point has to be taken **after** the consumers stop — the script validates its own output precisely because a "saved" file holding a refusal message is worse than no file |
| `purge`, `kafka-delete-records`, topic delete | the records | be certain which topic, and that nothing is still reading it (`kafka-admin.sh groups` shows a Stable group with no members — offsets kept, consumers gone) |
| deleting log segments by hand | Kafka's index of what it has; the broker may not come back | lower `retention.ms` and let Kafka do it |
| growing the partition count | keys written before the change keep their old partition, so per-key ordering is broken for the keys that moved | a new topic and a migration, if ordering matters |
| `--force` on a reassignment | consistency of the plan | re-generate the plan instead |

## Step four: one change at a time, with the observable written first

Before each change, write down what you expect to see and where you will see
it. Afterwards, check that exact thing.

| Change | The observable |
| --- | --- |
| start/restart a broker | `unhealthy` → under-replicated returns to zero |
| preferred leader election | `kafka-admin.sh leaders` → `Leader` is the first entry in `Replicas` |
| a reassignment | run `kafka-admin.sh reassign` again; it reports the move's progress |
| a retention change | `kafka-admin.sh config-show <topic>` → the override is in effect |
| an offsets reset | `kafka-admin.sh lag <group>` → the committed offset is where you put it |

If the observable does not move, revert before trying the next thing. Two
changes in flight and you no longer know which one is in play — which is how a
two-minute incident becomes a two-hour one.

**Rolling restarts: one broker, then wait for under-replicated to reach zero,
then the next.** Starting the second while the first is still catching up is the
ordinary way a safe cluster ends up below minISR.

## Step five: what to write down afterwards

- The timeline, in wall clock.
- The three answers at first look. They are the only record of what the cluster
  looked like before anyone touched it.
- Each change, and whether its observable moved.
- **Whether durability was traded, and for exactly how long.** A lowered minISR
  window or an unclean election is a property of the data now, not of the
  incident — whoever reads that topic next inherits it.
- Which quiet failure it turned out to be. The lists here and in
  [MULTI-NODE.md](MULTI-NODE.md) exist because these repeat.

## Other things worth knowing before you need them

**`acks=all` does not mean all replicas.** It means the in-sync set, whose floor
is `min.insync.replicas`. RF=3 with minISR=1 makes `acks=all` a one-copy
acknowledgement, and it looks identical in the producer config. Always read the
two numbers together.

**An ack is not an fsync.** Measured in this tree
([REPLICATION-LAB.md](REPLICATION-LAB.md)): `SIGKILL` on a broker loses nothing,
because the page cache survives the process. Destroying a replica does lose
data. Durability here is replica count, not flush settings — which is why the
answer to most durability questions is RF and minISR rather than a disk knob.

**Retention is a deadline, not a policy.** A consumer stopped on Friday against
a topic with 24-hour retention is a data-loss event by Saturday, and nothing
that monitors brokers will say a word. The number to alert on is lag against
retention, not lag.

**This fork's broker needs 1024M, not upstream's 620M.** The image adds the
OpenTelemetry Java agent, so a 400M heap plus metaspace, code cache, thread
stacks and the agent sits right at the old limit — and the healthcheck briefly
puts a second JVM in the same cgroup. The symptom was an OOM kill every ~17
seconds with `OOMKilled=false`. See [README.md](README.md).

**A probe can cause the incident.** The broker's healthcheck clears
`KAFKA_OPTS` so it does not start an agent-instrumented JVM for every check.
Without that the probe is slow *and* competing with the broker for the cgroup
limit.

**On the multi-node stack, most "clients cannot connect" is not the broker.** It
is an advertised listener nobody can resolve, or a certificate SAN that does not
carry the dialled address — and the second is reported as a handshake failure,
never as a name mismatch. `multinode.sh check` answers both before you start
reading broker logs.

**`DOCKER_BIND_IP` and `KAFKA_BIND_IP` are different decisions.** The brokers
need 9092 and 9093 reachable from the other nodes; that is not a reason to
publish Postgres, Valkey, OpenSearch and the Envoy admin port with them.
Remember that Docker's published ports are **not** filtered by ufw or firewalld
— its iptables chain runs first — so the filtering that counts lives outside the
host, in security groups or VPC rules.

**Rehearse somewhere it is cheap.** The `claude/kafka-chaos-bench` branch exists
for this. The fast-path failures are worth practising before the first time,
because every one of them is a decision under time pressure, and the wrong
decision in that list is the kind you cannot take back.

**The expensive failures are the quiet ones.** Everything in the fast table
announces itself. The ones that cost the most — a group silently reset to
`latest`, records expiring unread, an unclean election nobody noticed — look
like nothing at all on a dashboard that watches brokers.

## What was verified

| Verified | How |
| --- | --- |
| every `kafka-admin.sh` and `multinode.sh` command named here exists and does what is claimed | read from `src/kafka/kafka-admin.sh` and `src/kafka/multinode.sh` in this tree |
| the broker's log limits, memory limit and healthcheck behaviour | read from `compose.full.yaml` in this tree |
| the `kafka-log-dirs.sh` invocation | the form already used in [METRICS-MANUAL.md](METRICS-MANUAL.md) |
| "an ack is not an fsync" | measured, in [REPLICATION-LAB.md](REPLICATION-LAB.md) |
| the cgroup OOM reporting `OOMKilled=false` | observed in this fork; see [README.md](README.md) |

| Not verified | Why |
| --- | --- |
| any of the failures being induced and recovered from | the environment this was written in has no Docker daemon |
| the recovery times implied by "minutes" and "a calm moment" | they are operational practice, not measurements taken here. Measure your own once, on the chaos branch |
