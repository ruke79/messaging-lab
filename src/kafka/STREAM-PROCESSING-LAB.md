<!-- Copyright The OpenTelemetry Authors -->
<!-- SPDX-License-Identifier: Apache-2.0 -->

# Stream processing lab

A hands-on companion to *Mastering Kafka Streams and ksqlDB* (Mitch Seymour,
O'Reilly), chapters 2 to 12, run against the demo's own `orders` topic rather
than against a synthetic dataset.

It is in two halves, because the book is:

| Half | Chapters | Where | Interface |
| --- | --- | --- | --- |
| Kafka Streams | 2–7 | [`streams-lab/`](streams-lab/) | Kotlin, one topology per chapter |
| ksqlDB | 8–12 | [`ksqldb-lab/`](ksqldb-lab/) | SQL |

Both read the same topics. That is deliberate: ksqlDB *is* a Kafka Streams application
with a SQL front end, and running the two side by side over the same data is the
clearest way to see that the difference between them is the interface, not the engine.

Nothing here is part of the demo. Both halves are opt-in compose overlays, in
the same style as `compose.kafka-secure.yaml` and `compose.kafka-mirror.yaml`,
and no service in the demo changes when they are not up.

## Contents

* [Getting started](#getting-started)
* [Command reference](#command-reference)
* [The Kafka Streams half](#the-kafka-streams-half-chapters-27)
* [The ksqlDB half](#the-ksqldb-half-chapters-811)
* [Testing, monitoring and deployment](#testing-monitoring-and-deployment-chapter-12)
* [Where the book and Kafka 4.x disagree](#where-the-book-and-kafka-4x-disagree)
* [Things that will go wrong](#things-that-will-go-wrong)

## Getting started

The labs need the demo's Kafka and something producing orders, which means the
full profile. Every command is run from the repository root, and each step below
says what you should see before moving to the next one — most of the ways this
goes wrong are silent, so checking as you go is cheaper than debugging at the
end.

### 1. Start Kafka and the Streams lab

```shell
docker compose -f compose.yaml -f compose.full.yaml -f compose.kafka-streams.yaml up -d
docker compose ps kafka streams-lab
```

Both should read `Up`, and `kafka` should read `Up (healthy)`. The lab container
starts whichever exercise `STREAMS_LAB` names, defaulting to `stateless`;
`streams-lab.sh run` below replaces it, so there is nothing to undo here.

### 2. Create the topics

```shell
./src/kafka/streams-lab.sh topics
```

Expect one line per topic, `created` the first time and `exists` afterwards:

```text
created orders (3 partitions)
created orders.enriched (3 partitions)
...
created products (3 partitions, compacted)
created currency-rates (3 partitions, compacted)
```

These are created explicitly because the demo's broker runs with
`auto.create.topics.enable=false` — and because the partition counts are not
incidental. `orders.enriched` and `products` must match, or the stateful
exercise refuses to start with a co-partitioning error.

### 3. Seed the reference data

```shell
./src/kafka/streams-lab.sh seed catalog
```

```text
catalog OLJCESPC7Z National Park Foundation Explorascope
...
10 products, 33 currency rates
```

The ten product ids are the demo's own, taken from `src/postgresql/init.sql`, so
the joins match real orders rather than invented ones.

### 4. Run the first exercise

```shell
./src/kafka/streams-lab.sh run stateless
```

It prints what the exercise is meant to show, then the topology description,
then starts processing. Within a few seconds you should see order lines going
past:

```text
order <id>: 3 items
alert: 66VCHSJNUP at 1862.97 USD
```

`Ctrl-C` stops watching the log; it does not stop the lab. Check the output landed:

```shell
./src/kafka/streams-lab.sh peek orders.enriched 3
./src/kafka/streams-lab.sh internal      # the repartition topic flatMap cost
```

### Only one exercise runs at a time, and four of them need another one running

`streams-lab.sh run <lab>` replaces the `streams-lab` container. There is
exactly one, so starting an exercise stops whichever one was running before it.
That matters because the exercises are not all self-contained:

| Exercise | Reads | Needs running alongside it |
| --- | --- | --- |
| `topology` | `orders` | nothing — checkout feeds it |
| `stateless` | `orders` | nothing — checkout feeds it |
| `stateful` | `orders.enriched`, `products`, `currency-rates` | **`stateless`** |
| `windows` | `orders.enriched`, `payments` | **`stateless`** |
| `state` | `orders.enriched`, `products` | **`stateless`** |
| `processor` | `orders.enriched` | **`stateless`** |

`orders.enriched` is written by `stateless` and by nothing else. Starting
`windows` on its own stops `stateless`, the topic stops being fed, and the
exercise sits there with `No partitions were buffered locally` on every task --
correct behaviour on an input that has gone dry, and easy to mistake for a
broken lab.

So for those four, run `stateless` as a second container that keeps going:

```shell
STREAMS_LAB=stateless docker compose \
  -f compose.yaml -f compose.full.yaml -f compose.kafka-streams.yaml \
  run -d --no-deps --name streams-lab-stateless streams-lab

./src/kafka/streams-lab.sh run windows     # or stateful, state, processor
```

Check it is actually feeding the topic before blaming the exercise:

```shell
docker logs --tail 5 streams-lab-stateless
./src/kafka/streams-lab.sh peek orders.enriched 3
```

and remove it when you are done with that group of exercises:

```shell
docker rm -f streams-lab-stateless
```

### If no orders are arriving

The demo's load generator produces orders on its own, but if `orders` is empty —
a partial demo, or a machine where the demo's images will not pull — the lab can
produce them itself in the shape checkout does:

```shell
./src/kafka/streams-lab.sh seed orders 60
```

This exists for running the labs against a bare broker, and because the windowed
exercises need timestamps spread over a known range, which a live shop will not
give you on demand. When the demo's own checkout is running, prefer it.

### 5. Add the ksqlDB half

```shell
docker compose -f compose.yaml -f compose.full.yaml \
    -f compose.kafka-streams.yaml -f compose.kafka-ksqldb.yaml up -d
docker compose ps ksqldb-server        # wait for Up (healthy); it takes ~30s

./src/kafka/ksqldb-lab.sh run 01-collections.sql
./src/kafka/ksqldb-lab.sh run 02-enrichment.sql
./src/kafka/ksqldb-lab.sh run 03-aggregations.sql
```

Each file prints its statements and their results. After 02 and 03 you should
see `Created query with ID CSAS_…` / `CTAS_…` lines — those are persistent
queries, and they keep running after the CLI disconnects. Confirm:

```shell
./src/kafka/ksqldb-lab.sh queries       # every query should read RUNNING
./src/kafka/ksqldb-lab.sh sql "SELECT product_id, revenue_usd FROM revenue_by_product;"
```

The connector exercise needs one extra step, because the ksqlDB image ships no connector
plugins at all:

```shell
./src/kafka/ksqldb-lab.sh plugins
docker compose -f compose.yaml -f compose.full.yaml \
    -f compose.kafka-streams.yaml -f compose.kafka-ksqldb.yaml up -d --force-recreate --wait ksqldb-server
./src/kafka/ksqldb-lab.sh run 04-connect.sql
./src/kafka/ksqldb-lab.sh sink          # what the file sink has written
```

`--wait` matters here: `up -d` returns as soon as the container starts, not once
the KSQL REST server is actually answering, and `ksqldb-lab.sh` only checks that
the container exists, not that it is healthy. Without `--wait`, `run
04-connect.sql` racing the JVM's own startup fails with a plain "Connection
refused" that has nothing to do with the connector.

Then explore interactively:

```shell
./src/kafka/ksqldb-lab.sh cli           # paste queries from 05-queries.sql
```

### 6. Stop, or start over

```shell
# stop the lab containers, keep the topics
docker compose -f compose.yaml -f compose.full.yaml \
    -f compose.kafka-streams.yaml -f compose.kafka-ksqldb.yaml stop streams-lab ksqldb-server

# rewind one exercise properly
./src/kafka/streams-lab.sh reset stateful

# remove the ksqlDB queries and their topics
./src/kafka/ksqldb-lab.sh drop
```

`reset` matters more than it looks. Deleting a consumer group is *not* a reset:
the repartition topics keep everything the previous run wrote, so the next run
reads them and refills them. Measured here, the windowed join emitted 276
records for 129 line items after a group delete, and exactly 129 after `reset`,
which runs `kafka-streams-application-reset` and deletes the internal topics
too.

Two things about the order of all this, both of which cost real debugging time
to find.

**ksqlDB reads `orders.enriched`, not `orders`.** The demo's `orders` topic
carries protobuf with no schema registry, and ksqlDB needs a registry to read
protobuf. The Streams half does the protobuf decoding and hands ksqlDB JSON.
That constraint is worth knowing rather than hiding: it is the most common
reason a real ksqlDB deployment ends up needing Schema Registry.

**Reference data first, then queries, then traffic.** A stream-table join
started against a topic that already holds history races its own table: the
stream is read at full speed while the table is still loading, and every record
that arrives before its table row does is joined against nothing. Measured on
this lab, with the queries created after 129 line items were already on the
topic:

| | joined |
| --- | --- |
| `INNER JOIN currency_rates`, queries created over existing history | 3 of 129 |
| the same, with `max.task.idle.ms=10s` (what the overlay now sets) | 24 of 129 |
| the same, on traffic arriving after the queries were running | 42 of 42 |

The `LEFT JOIN` against the catalog hid the same race instead of failing: 126 of
129 records came out as `unknown product`, with no error anywhere. Getting a
number rather than an exception is what makes this worth doing on purpose once.

The remedy is not a setting, it is an order of operations — create the
collections and the persistent queries, then send traffic. If you must run over
existing history, expect to drop the derived streams and recreate them once the
tables are warm.

### Running against the three broker cluster

Everything above assumes the demo's single broker. `compose.kafka-streams.yaml`
is written for it — one bootstrap address, and one replica for every topic the
lab creates — and both of those are wrong on `compose.kafka-cluster.yaml`. The
replication one does not merely waste the other two brokers; it stops the lab
from running.

The cluster's brokers carry `min.insync.replicas=2`. A new topic inherits that
unless it says otherwise, and a one-replica topic can never have two replicas in
sync. Kafka Streams writes to its own repartition and changelog topics with
`acks=all` — `enable.idempotence` has been the producer default since 3.0, and
Streams does not override `acks` for at-least-once — so every write to them
comes back `NOT_ENOUGH_REPLICAS`. ksqlDB fails the same way and sooner: its
command topic is written before any query is accepted, so the server never
becomes ready and no query error is ever printed.

One command does the whole sequence, and nothing but the Streams half -- no ksqlDB:

```shell
make start-kafka-streams-cluster        # or ./src/kafka/start-streams-cluster.sh
```

It recreates the three brokers once and waits for them, checks that three are
actually answering before anything asks for a `replication.factor=3` topic,
brings the rest up *without* `--force-recreate` (which would recreate the
brokers again and take the topics with them), then creates the lab's topics and
seeds the reference data. It exports `EXTRA_COMPOSE_FILES` and
`STREAMS_LAB_REPLICATION_FACTOR` for you, so `streams-lab.sh` in that same shell
is already configured. Options: `--run <lab>`, `--brokers-only`, `--no-seed`,
`--keep`.

Doing it by hand instead, this file goes after both of the overlays it joins:

```shell
docker compose -f compose.yaml -f compose.full.yaml \
    -f compose.kafka-cluster.yaml \
    -f compose.kafka-streams.yaml -f compose.kafka-streams-cluster.yaml \
    -f compose.kafka-ksqldb.yaml -f compose.kafka-ksqldb-cluster.yaml up -d
```

Drop the last two files if you are not running the ksqlDB half. Omitting
`compose.kafka-ksqldb.yaml` while keeping its cluster file fails immediately
with *service "ksqldb-server" has neither an image nor a build context
specified*, which is the order above being enforced rather than a bug.

`streams-lab.sh` creates the lab's own topics from the host rather than from the
container, so it needs the replication factor in the shell too, and it needs to
be told about the extra overlays or it reports the cluster's brokers as orphans:

```shell
export EXTRA_COMPOSE_FILES="-f compose.kafka-cluster.yaml -f compose.kafka-streams-cluster.yaml"
export STREAMS_LAB_REPLICATION_FACTOR=3
./src/kafka/streams-lab.sh topics
```

Never answer that orphan warning with `--remove-orphans`: it deletes the very
brokers the lab is running against.

One consequence worth expecting. A ksqlDB service id *is* its set of internal
topics, and their replication factor is fixed when they are created — switching
an existing id from one broker to three does not re-create them. So
`compose.kafka-ksqldb-cluster.yaml` also moves the id to
`streams_lab_cluster_`, and a cluster run starts clean rather than inheriting
one-replica topics the cluster's min ISR then rejects. Queries you registered on
the single broker are not visible there; re-run the SQL files.

## Command reference

Every command the two drivers accept, in one place. Both print the same list with
`--help`.

### `streams-lab.sh` — the Kafka Streams half

| Command | What it does |
| --- | --- |
| `topics` | create the topics the labs read and write, with matching partition counts |
| `seed catalog` | the ten products and 33 currency rates the joins need |
| `seed orders <n>` | produce `n` orders in checkout's shape, for a bare broker |
| `seed payments` | one payment per order, so the windowed join has a second stream |
| `seed poison` | one unparseable record, to exercise the deserialization handler |
| `seed tombstone <id>` | a null value, which deletes that key from the catalog table |
| `run <lab>` | start one exercise and follow its log |
| `logs` | follow the running exercise without restarting it |
| `peek <topic> [n]` | read `n` records from a lab topic |
| `query <path>` | an interactive query, e.g. `query store/revenue-by-product` |
| `internal` | the repartition and changelog topics the exercises created |
| `lag [lab]` | consumer lag for that exercise's application id |
| `reset [lab]` | rewind offsets *and* delete internal topics, then start clean |

The six exercise names for `run`: `topology`, `stateless`, `stateful`, `windows`,
`state`, `processor`.

Some exercises change behaviour by environment variable, which is the point of those
exercises rather than a configuration detail:

| Variable | Default | Try |
| --- | --- | --- |
| `STREAMS_LAB_API` | `dsl` | `processor` — the same dataflow via the Processor API |
| `STREAMS_LAB_THREADS` | `1` | `6` — more threads than partitions, and watch them idle |
| `STREAMS_LAB_SUPPRESS` | `false` | `true` — one record per window instead of many |
| `STREAMS_LAB_CACHE_BYTES` | `10485760` | `0` — every intermediate update, not just the last |
| `STREAMS_LAB_STANDBYS` | `1` | standby replicas for the state exercise |

```shell
STREAMS_LAB_SUPPRESS=true ./src/kafka/streams-lab.sh run windows
```

### `ksqldb-lab.sh` — the ksqlDB half

| Command | What it does |
| --- | --- |
| `run <file.sql>` | run one of the lab's SQL files |
| `all` | run 01 through 03 in order |
| `sql "<statement>"` | run a single statement |
| `cli` | an interactive ksqlDB prompt |
| `queries` | the persistent queries, streams and tables, with their state |
| `plugins` | fetch the file connector out of a Kafka image (needed by 04) |
| `test` | `ksql-test-runner` over the lab's cases — no broker required |
| `drop` | drop every stream, table and connector the lab created |
| `sink` | what the file sink connector has written |

### Tests, which need nothing running

Both halves have tests that use a simulated runtime rather than a cluster, so
they are the fastest way to check a change:

```shell
(cd src/kafka/streams-lab && ./gradlew test)   # TopologyTestDriver, 8 tests
./src/kafka/ksqldb-lab.sh test                 # ksql-test-runner
```

## The Kafka Streams half (chapters 2–7)

Six exercises, one per chapter, selected by name:

```shell
./src/kafka/streams-lab.sh run <topology|stateless|stateful|windows|state|processor>
```

Each prints what it is meant to show and then its own topology description
before reading a single record. The description *is* the exercise:
sub-topologies, repartition topics and state stores are all visible in it, so
the cost of an operator can be seen before it is paid.

### Chapter 2 — Getting Started with Kafka Streams

**What the chapter says.** Kafka Streams is a library, not a cluster: you add a
dependency, and your application is the deployment unit. That is its main
difference from Flink or Spark Streaming, which need a processing cluster in
front of them. It processes one event at a time rather than in micro-batches,
and it targets streaming only — a Kappa architecture, not a Lambda one.

A program is a **topology**: a directed acyclic graph of source, stream and sink
processors. Every time the topology reads a new source topic it is split into a
**sub-topology**, and sub-topologies exchange data only through Kafka, never in
memory. The unit of parallelism is the **task**, and the task count is fixed by
`max(partitions of the source topics)` — threads (`num.stream.threads`) only
decide how those tasks are distributed, never how many there are. Processing is
depth-first: one record traverses the whole sub-topology before the next one is
picked up.

Two APIs sit on top of that: the **DSL**, functional and terse, and the
**Processor API**, verbose and complete. And two ways to model a topic: a
**stream** (inserts, every record is a fact) or a **table** (updates, only the
latest per key), which are two views of the same log — the stream/table duality.
`KStream`, `KTable` and `GlobalKTable` are the DSL's spellings of that idea.

**The exercise.** `run topology` builds one dataflow twice, once per API.

```shell
./src/kafka/streams-lab.sh run topology                       # the DSL version
STREAMS_LAB_API=processor ./src/kafka/streams-lab.sh run topology
```

Look at the printed description. The DSL version has **three sub-topologies**,
because it reads `orders` and then reads back the two topics it just wrote. Then
run it with more threads than there are partitions and watch the extra threads
sit idle:

```shell
STREAMS_LAB_THREADS=6 ./src/kafka/streams-lab.sh run topology
```

Three partitions means three tasks means three useful threads, whatever you configure.

### Chapter 3 — Stateless Processing

**What the chapter says.** Stateless operators process one record with no memory
of any other: `filter`, `filterNot`, `map`, `mapValues`, `flatMap`,
`flatMapValues`, `selectKey`, `branch`, `merge`, `foreach`, `peek`, `to`. No
state store, no changelog, nothing to restore after a failure.

Two things dominate the chapter in practice. First, **serdes**: Kafka Streams
needs to know how to read and write every key and value, a topology's
correctness rests entirely on them, and a deserialization failure is the most
common way one of these applications dies. The
`default.deserialization.exception.handler` decides whether a bad record kills
the application (`LogAndFail`, the default) or is skipped (`LogAndContinue`).
Second, **key-changing operators**: `selectKey`, `map` and `flatMap` may change
the key, which marks the stream for repartitioning, and the repartition is a
full round trip through a new Kafka topic.

**The exercise.** `run stateless` turns one order into one record per line item,
rekeyed by product id, and routes the expensive ones aside.

```shell
./src/kafka/streams-lab.sh run stateless
./src/kafka/streams-lab.sh peek orders.enriched 5
./src/kafka/streams-lab.sh peek orders.alerts 5
./src/kafka/streams-lab.sh internal        # the repartition topic that flatMap cost
```

Then break it on purpose:

```shell
./src/kafka/streams-lab.sh seed poison     # a record that is not an OrderResult
./src/kafka/streams-lab.sh logs
```

The lab survives it and logs a warning, because it sets `LogAndContinue`. Remove
that one line from `StatelessLab.configure` and the same record takes the whole
application down — which is the default, and is the right default for a payments
pipeline and the wrong one for a metrics pipeline.

### Chapter 4 — Stateful Processing

**What the chapter says.** Stateful operators — `join`, `count`, `reduce`,
`aggregate`, the windowed variants — need to remember something, and what they
remember lives in a **state store**: embedded (in the same process, not over a
network), key-based, multi-access, and fault tolerant by way of a changelog
topic. RocksDB by default, in-memory if you ask.

**Joins** come in three operators (`join`, `leftJoin`, `outerJoin`) and four
types: KStream-KStream (windowed, co-partitioning required), KTable-KTable
(co-partitioning required), KStream-KTable (co-partitioning required), and
KStream-GlobalKTable (no co-partitioning). **Co-partitioning** means both sides
are keyed on the same field with the same partitioner *and have the same
partition count* — the last of which is checked at startup and throws if
violated. A `GlobalKTable` escapes all of that by replicating the whole table to
every instance, which is why it is only for small, mostly-static data.

**Interactive queries** expose a state store for reading, which is what turns a
Kafka Streams application into a queryable microservice rather than only a
pipeline.

**The exercise.** `run stateful` joins line items to the catalog (KTable) and to
the currency rates (GlobalKTable), then keeps a running total per product.

```shell
./src/kafka/streams-lab.sh run stateful
./src/kafka/streams-lab.sh query store/revenue-by-product
./src/kafka/streams-lab.sh query store/revenue-by-product/OLJCESPC7Z
./src/kafka/streams-lab.sh query instances
```

Cause the co-partitioning failure on purpose — it is the one error in this
chapter that is loud, and worth seeing once so it is recognisable later:

```shell
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 \
    --delete --topic products
# kafka-admin.sh has no topic delete on purpose: `purge` empties a topic but leaves it,
# and this exercise needs the partition count itself to change.
# recreate it with the wrong partition count
docker run --rm --network <net> apache/kafka:4.3.1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka:9092 --create --topic products --partitions 1 \
    --replication-factor 1 --config cleanup.policy=compact
./src/kafka/streams-lab.sh run stateful
```

It fails at startup with a co-partitioning error naming both topics. Put it back
with `streams-lab.sh topics` and `seed catalog`.

The quieter failure is in the tests: `StatefulLabTest` asserts that a line item
for a product missing from the catalog simply *disappears*, because the join is
an inner join. Nothing fails, nothing is logged, the number is just wrong.
`leftJoin` is the safer default whenever the table is allowed to lag behind the
stream.

### Chapter 5 — Windows and Time

**What the chapter says.** Time is the substrate. **Event time** is when the
thing happened, **ingestion time** is when the broker received it, **processing
time** is when your code saw it; a `TimestampExtractor` decides which one the
topology runs on, and the default reads the record's own timestamp. **Stream
time** is the highest timestamp seen so far and only moves forward when records
arrive — an idle stream's clock is frozen.

Four window types: **tumbling** (fixed, non-overlapping, epoch-aligned),
**hopping** (fixed, overlapping, epoch-aligned), **session** (variable, defined
by an inactivity gap, per key), and **sliding** (bounded by the difference
between two timestamps, for joins and, since 2.7, for aggregations). A **grace
period** is how long a window still accepts records that arrive late; after it,
they are dropped. **Suppression** (`Suppressed.untilWindowCloses`) turns a
window's stream of intermediate updates into a single final result, at the cost
of latency and memory.

**The exercise.** `run windows` runs all three window shapes over one stream.

```shell
./src/kafka/streams-lab.sh seed payments            # the other side of the join
./src/kafka/streams-lab.sh run windows
./src/kafka/streams-lab.sh query window/revenue-by-minute/OLJCESPC7Z
./src/kafka/streams-lab.sh peek orders.sessions 5
./src/kafka/streams-lab.sh peek orders.settled 5
```

Then run it again with suppression on:

```shell
STREAMS_LAB_SUPPRESS=true ./src/kafka/streams-lab.sh run windows
```

The same window now produces one record instead of many — and produces nothing
at all until a later record pushes stream time past the window's end plus the
grace period. If the demo's order flow is quiet, the last window stays open
indefinitely. That is not a bug, and it is the single most surprising thing in
the chapter.

### Chapter 6 — Advanced State Management

**What the chapter says.** State is the expensive part, and **rebalancing** is
what makes you pay for it. State stores are backed by **changelog topics**
(`<application.id>-<store>-changelog`), replayed to rebuild a store after a
loss; `Materialized.withLoggingEnabled(configs)` is where their topic
configuration is set, and it cannot be changed through that API after creation.
**Standby replicas** (`num.standby.replicas`) keep warm copies so a failover
does not replay a changelog. Kafka Streams already uses a **sticky assignor** to
return tasks to their previous owner, and since 2.4 **incremental cooperative
rebalancing** means healthy instances no longer surrender their tasks during a
rebalance. **Static membership** (`group.instance.id`, with a longer
`session.timeout.ms`) stops a rolling restart from rebalancing at all.

Controlling size matters too: **tombstones** (a null value) delete a key,
windowed stores have a **retention** period, and aggressive **compaction**
settings bound how much has to be replayed. **Record caches**
(`statestore.cache.max.bytes`, `commit.interval.ms`) deduplicate updates to the
same key before they reach the changelog and the downstream — fewer writes,
higher latency.

**The exercise.** `run state` is a dull topology wrapped in all of the above.

```shell
./src/kafka/streams-lab.sh run state
./src/kafka/streams-lab.sh internal              # the changelog topic it created
./src/kafka/streams-lab.sh seed tombstone HQTGWGPNH4
```

The tombstone line appears in the log as a delete, not as an empty row.

Watch the cache do its job by turning it off:

```shell
STREAMS_LAB_CACHE_BYTES=0 STREAMS_LAB_COMMIT_MS=1000 ./src/kafka/streams-lab.sh run state
```

Same aggregation, many times the output: every intermediate update is emitted
instead of only the last one per commit interval.

Watch a restore by destroying the local state:

```shell
./src/kafka/streams-lab.sh reset state
./src/kafka/streams-lab.sh run state             # the restore listener reports the replay
```

### Chapter 7 — Processor API

**What the chapter says.** The Processor API is what the DSL compiles to, and it
is worth dropping to when you need one of three things: a function that runs
**on a schedule** rather than per record, **record metadata** (topic, partition,
offset, headers), or **direct access to a state store**. `context.schedule`
takes a `PunctuationType`: `STREAM_TIME` fires on the stream's clock and stops
when the stream goes idle; `WALL_CLOCK_TIME` fires on the system clock and keeps
going regardless. The two mix with the DSL through `process` and
`processValues`.

**The exercise.** `run processor` keeps the same running total with a
`Processor`, and schedules both punctuators.

```shell
./src/kafka/streams-lab.sh run processor
./src/kafka/streams-lab.sh peek orders.stats 5
```

Stop the order flow (`docker compose stop load-generator`) and watch: the
wall-clock snapshots keep coming, the stream-time ones stop. That is the same
mechanism that keeps a window open on an idle stream in chapter 5, seen
directly.

### Running each exercise, step by step

Every exercise below assumes Kafka and the Streams lab are up and the topics exist
(`Getting started`, steps 1 and 2). `Ctrl-C` stops watching a log; it does not stop
the exercise.

#### Chapter 2 — `topology`

```shell
./src/kafka/streams-lab.sh run topology
```

Read the printed description: three sub-topologies, and one task per partition
of the widest source topic. Then compare the two APIs and the thread count:

```shell
STREAMS_LAB_API=processor ./src/kafka/streams-lab.sh run topology
STREAMS_LAB_THREADS=4 ./src/kafka/streams-lab.sh run topology
```

In the four-thread run, find `capacity: 4 assigned: 9` in the assignor log: nine
tasks either way, only their distribution changes.

#### Chapter 3 — `stateless`

```shell
./src/kafka/streams-lab.sh run stateless
./src/kafka/streams-lab.sh peek orders.enriched 3
./src/kafka/streams-lab.sh internal          # the repartition topic selectKey cost
```

Then produce a record that is not an `OrderResult` and watch it be skipped
rather than kill the application, which is what `LogAndContinueExceptionHandler`
buys:

```shell
./src/kafka/streams-lab.sh seed poison
```

#### Chapters 4 to 7 — keep `stateless` running

All four read `orders.enriched`. Start the feeder once and leave it up for the whole
group:

```shell
STREAMS_LAB=stateless docker compose \
  -f compose.yaml -f compose.full.yaml -f compose.kafka-streams.yaml \
  run -d --no-deps --name streams-lab-stateless streams-lab
```

#### Chapter 4 — `stateful`

```shell
./src/kafka/streams-lab.sh seed catalog       # products + currency-rates
./src/kafka/streams-lab.sh run stateful
```

The running total appears as `<product> -> <amount> USD over <n> items`. Query
the store directly, which is the point of the exercise:

```shell
./src/kafka/streams-lab.sh query store/revenue-by-product
./src/kafka/streams-lab.sh query store/revenue-by-product/9SIQT8TOJO
./src/kafka/streams-lab.sh query instances
```

Restart it and compare the two startups: the first says `did not find checkpoint
offset`, the second `initialized from checkpoint with offset <n>`.

#### Chapter 5 — `windows`

```shell
./src/kafka/streams-lab.sh seed payments      # the sliding join needs the other side
./src/kafka/streams-lab.sh run windows
```

Three windows, three outputs, and each is read from its own topic rather than
from the log:

```shell
./src/kafka/streams-lab.sh peek orders.revenue.by-minute 5   # tumbling
./src/kafka/streams-lab.sh peek orders.sessions 5            # session
./src/kafka/streams-lab.sh peek orders.settled 5             # sliding join
./src/kafka/streams-lab.sh query window/revenue-by-minute/9SIQT8TOJO
```

A session line reads `<country>@<start> -> <n> items between <start> and <end>`.
One with `start == end` is a single order that nothing followed within the 30
second inactivity gap; a long one is orders that kept the gap from elapsing.
Then run it again with suppression on and compare:

```shell
STREAMS_LAB_SUPPRESS=true ./src/kafka/streams-lab.sh run windows
```

With it off, a window is emitted on every update. With it on, once, when it
closes -- and "closes" means a record arrived with a timestamp past the window
end plus the grace period, not that the wall clock passed it. Count with
`kafka-get-offsets.sh` rather than `peek`, which re-reads from the beginning and
shows the same records every time:

```shell
docker run --rm --network opentelemetry-demo apache/kafka:4.3.1 \
  /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic orders.sessions
```

Emission also waits on the commit interval, 30 seconds by default, so allow for
that before concluding a window did not close.

#### Chapter 6 — `state`

```shell
./src/kafka/streams-lab.sh run state
```

Watch the restore listener report the replay, then force a restore and watch it
again:

```shell
docker restart streams-lab
./src/kafka/streams-lab.sh logs
```

The record cache is what decides how much of the intermediate state ever reaches
the changelog. Turn it off and the same input produces far more output:

```shell
STREAMS_LAB_CACHE_BYTES=0 ./src/kafka/streams-lab.sh run state
STREAMS_LAB_COMMIT_MS=1000 ./src/kafka/streams-lab.sh run state
```

`streams-lab.sh reset state` wipes offsets and local state, which is the
supported way to replay an exercise from the beginning -- deleting the consumer
group alone leaves stale repartition data behind.

#### Chapter 7 — `processor`

```shell
./src/kafka/streams-lab.sh run processor
./src/kafka/streams-lab.sh peek orders.stats 5
```

Two punctuators run side by side. The `WALL_CLOCK_TIME` one keeps firing when
the stream goes quiet; the `STREAM_TIME` one stops, because stream time only
moves when records arrive. Stop the demo's checkout for a minute and only one of
them keeps printing:

```shell
docker stop checkout && sleep 60 && docker start checkout
```

#### When the group is done

```shell
docker rm -f streams-lab-stateless
```

## The ksqlDB half (chapters 8–11)

```shell
./src/kafka/ksqldb-lab.sh run 01-collections.sql
./src/kafka/ksqldb-lab.sh run 02-enrichment.sql
./src/kafka/ksqldb-lab.sh run 03-aggregations.sql
./src/kafka/ksqldb-lab.sh run 04-connect.sql
./src/kafka/ksqldb-lab.sh cli              # then paste from 05-queries.sql
```

### Chapter 8 — Getting Started with ksqlDB

**What the chapter says.** ksqlDB is a Kafka Streams application with a SQL
engine and a REST service in front of it, plus optional Kafka Connect
integration. It resembles a database — DDL and DML, schemas, materialized views,
a network service, built-in functions — and differs in the ways that matter: its
storage is Kafka, its replication is Kafka's, its consistency is eventual, and
it has two kinds of query rather than one. Deployment is either **interactive**
(clients submit statements over REST; every statement goes into a command topic
so all servers run it) or **headless** (the server runs exactly the queries in
`queries.file` and the REST API accepts nothing new).

**The exercise.** `01-collections.sql` declares the collections and nothing
else. Read `DESCRIBE orders_enriched` and note the `KEY` column: naming the
record key is what makes the join in the next file legal. `SHOW STREAMS` and
`SHOW TABLES` show the same distinction as chapter 2's `KStream` versus
`KTable`, in SQL.

### Chapter 9 — Data Integration with ksqlDB

**What the chapter says.** Connect moves data between Kafka and external systems
through **connectors** (source or sink), **tasks**, **workers** and
**converters**. ksqlDB can drive it in **external** mode (a separate Connect
cluster) or **embedded** mode (a worker inside the ksqlDB server). Embedded is
simpler and shares a fate: a connector failure takes the SQL engine with it. The
**converter** is what turns a Kafka record into the connector's idea of a row,
and the choice of converter is where schema formats come in — Avro, Protobuf and
JSON-with-schema all require Schema Registry; plain JSON and the `Kafka*`
converters do not.

**The exercise.** `04-connect.sql` creates a file sink over `orders.usd` using the
embedded worker configured in `ksqldb-lab/connect.properties`.

```shell
./src/kafka/ksqldb-lab.sh plugins      # the ksqlDB image ships no connectors at all
docker compose ... up -d --force-recreate --wait ksqldb-server
./src/kafka/ksqldb-lab.sh run 04-connect.sql
./src/kafka/ksqldb-lab.sh sink
```

A file sink because a file is the one external system this demo is guaranteed to
have; a JDBC or Elasticsearch connector is configured identically apart from the
class name and the connection properties.

Three failures worth causing on the way, because all three are quiet:

* The ksqlDB image bundles **no connector plugins**, only Connect's own test doubles.
  `CREATE SINK CONNECTOR` fails with "Failed to find any class that implements
  Connector" and then lists the mocks, which reads like a typo in the class name.
* A plugin jar built against a **much newer Connect API** is ignored by the
  scanner with nothing in the log to say a jar was rejected — the connector is
  simply still missing. `plugins` therefore pulls the connector from Kafka 3.7,
  not from the demo's 4.3.1, because ksqlDB 0.29 embeds Connect from Confluent
  7.5.
* A connector whose **task** cannot start still reports `RUNNING`. Point the
  sink at a path its user cannot write and `SHOW CONNECTORS` says RUNNING,
  `DESCRIBE CONNECTOR` says `0/0 tasks` and carries the real error. The
  connector and its tasks have separate states, and only the second one tells
  you whether any data is moving.

### Chapter 10 — Stream Processing Basics with ksqlDB

**What the chapter says.** Collections are created over topics with `CREATE
STREAM` and `CREATE TABLE`; the `WITH` clause carries `KAFKA_TOPIC`,
`VALUE_FORMAT`, `PARTITIONS`, `REPLICAS`, `TIMESTAMP` and `TIMESTAMP_FORMAT`.
Types run from `BOOLEAN` and `BIGINT` through `DECIMAL`, `ARRAY`, `MAP` and
`STRUCT`, and custom types can be registered. Reshaping is projection,
flattening of nested structures, casting, and conditional expressions for `NULL`
handling.

**The exercise.** `02-enrichment.sql` is entirely this chapter and the join half
of the next: `COALESCE` for the missing catalog row, `CASE` for the value band,
`UCASE` for normalising the country, `CAST` for the converted amount.

### Chapter 11 — Intermediate and Advanced Stream Processing

**What the chapter says.** Joins in ksqlDB carry the same rules as in Kafka
Streams — stream-stream joins must be windowed with `WITHIN`, joins across
collections need matching keys and partition counts, and `PARTITION BY` is the
SQL spelling of `selectKey` plus a repartition topic. Aggregations always return
a **table**, need `GROUP BY`, and every non-aggregate column in the projection
must appear in the `GROUP BY`. Windows are `WINDOW TUMBLING`, `WINDOW HOPPING`
and `WINDOW SESSION`, each accepting a `GRACE PERIOD`. Grouping by several
columns produces a composite key joined by `|+|`, which a pull query has to
spell out. User-defined functions (UDF, UDAF, UDTF) are Java classes dropped
into the extension directory.

**The exercise.** `03-aggregations.sql` builds three tables — unwindowed,
tumbling and session — over `orders_usd`. Then `05-queries.sql` shows the split
that matters:

* **Push** (`EMIT CHANGES`) subscribes to changes and never ends on its own.
* **Pull** returns the current state and stops, and is only possible against a table
  ksqlDB materialized itself.

The pull query against `revenue_by_product` is the interactive query from
chapter 4 of the Streams half, reached over SQL rather than over an HTTP handler
you wrote yourself. Comparing `streams-lab.sh query
store/revenue-by-product/OLJCESPC7Z` with `SELECT ... FROM revenue_by_product
WHERE product_id = 'OLJCESPC7Z';` is the single clearest demonstration that the
two halves are the same engine.

## Testing, monitoring and deployment (chapter 12)

**What the chapter says.** ksqlDB queries are tested with
**`ksql-test-runner`**, which takes a statements file, an input file and an
expected-output file and needs no broker. Kafka Streams topologies are tested
with **`kafka-streams-test-utils`**: `TopologyTestDriver` runs the real topology
in a simulated runtime, and `MockProcessorContext` unit-tests a single
processor. Benchmarking is JMH for the code and the Kafka console perf tools for
the cluster. Monitoring means consumer lag, throughput, the JMX metrics Kafka
Streams already exports, and log rates. Deployment means containers, and
headless mode for anything you do not want changed by hand.

**The exercises.**

```shell
# Topology tests: no broker, no network, run anywhere
(cd src/kafka/streams-lab && ./gradlew test)

# ksqlDB query tests: same idea, in SQL
./src/kafka/ksqldb-lab.sh test

# Monitoring: lag per exercise, and the internal topics each one created
./src/kafka/streams-lab.sh lag stateful
./src/kafka/streams-lab.sh internal
./src/kafka/kafka-admin.sh groups

# Headless deployment: the server runs headless.sql and accepts nothing else
docker compose -f compose.yaml -f compose.full.yaml -f compose.kafka-streams.yaml \
    -f compose.kafka-ksqldb.yaml -f compose.kafka-ksqldb-headless.yaml up -d ksqldb-server
```

While headless is up, `ksqldb-lab.sh` stops working. That is the point — there
is nothing to submit statements to.

The demo already covers the metrics half of the chapter better than a lab could:
the broker runs with the OpenTelemetry Java agent and a JMX target, so Kafka's
own metrics are already in the collector. See [`README.md`](README.md).

## Where the book and Kafka 4.x disagree

The book is written against Kafka Streams 2.7; the demo runs 4.3. Several APIs
it uses by name were deprecated and then removed, and the compiler error you get
is not always obvious. This is the mapping the lab code uses:

| The book (2.7) | Kafka 4.x |
| --- | --- |
| `TimeWindows.of(size)` | `TimeWindows.ofSizeWithNoGrace(size)` / `ofSizeAndGrace(size, grace)` |
| `SessionWindows.with(gap)` | `SessionWindows.ofInactivityGapWithNoGrace(gap)` / `…AndGrace(gap, grace)` |
| `JoinWindows.of(diff)` | `JoinWindows.ofTimeDifferenceWithNoGrace(diff)` / `…AndGrace(diff, grace)` |
| `stream.branch(p1, p2)` returning an array | `stream.split().branch(p, Branched.as(name))…` returning a `Map` |
| `stream.through(topic)` | `stream.repartition(Repartitioned…)` |
| `transform` / `transformValues` | `process` / `processValues` |
| `cache.max.bytes.buffering` | `statestore.cache.max.bytes` |
| `default.deserialization.exception.handler` | `deserialization.exception.handler` |

The grace-period change is more than a rename. In 2.7 a window had a 24-hour
default grace period; from 3.0 you must choose, and `…WithNoGrace` means late
records are dropped immediately. Every window in this lab names its grace period
explicitly for that reason.

## Things that will go wrong

### "Processed 0 total records", and why lag cannot tell you

A lab reaches RUNNING, its consumer group shows no lag, and its store stays
empty. The container log says what is actually happening:

```text
Processed 0 total records, polled 1198 times and committed 0 total tasks
task [0_1] Partition orders.enriched-1 has fetched lag of 0
           Partition products-1 has fetched lag of 0
           No partitions were buffered locally, so this task is not ready
```

It has processed nothing, because there was nothing to read: the committed
offsets were already at the end of the input topics when it started.

`Processed 0` on its own is not a fault, and the store settles which case you
are in:

| | |
| --- | --- |
| `Processed 0`, store **empty** | nothing ever reached the topology |
| `Processed 0`, store **populated** | caught up and idle, which is correct |

The second is the normal state of the stateful lab whenever the stateless one is
not running, since only stateless writes `orders.enriched` and only one exercise
runs at a time.

The trap is that `kafka-admin.sh lag` cannot distinguish this from success.
`CURRENT-OFFSET == LOG-END-OFFSET` with `LAG 0` means either "read everything"
or "started at the end and read nothing", and the two look identical. Only
`Processed N total records` in the container log separates them.

So read the log before reasoning about the topology. A join that produced
nothing invites a search through keys, co-partitioning and record timestamps,
and all of that is wasted if the records never arrived at the join. Ask "did it
process anything?" first, and only then "did the join match?".

Two ways to give it something to read:

```shell
# let new records arrive -- offsets at the end means new ones are still read
./src/kafka/streams-lab.sh run stateless     # fills orders.enriched
./src/kafka/streams-lab.sh run stateful      # joins what stateless just wrote

# or rewind, to reprocess what is already there
./src/kafka/streams-lab.sh reset stateful
```

### Local state that outlived the cluster it describes

```text
OffsetOutOfRangeException: Fetch position FetchPosition{offset=20 ...}
    is out of range for partition currency-rates-2
Updating global state failed due to inconsistent local state.
ClientState - Task 0_0 had endOffsetSum=0 smaller than offsetSum=19 ...
    This probably means the task is corrupted
```

The lab's RocksDB directory is a **named** volume, `streams-lab-state`, so it
survives things that empty the broker. Recreating the brokers -- which the demo's
brokers cannot avoid, since they keep their log directory inside the container --
takes every topic and every changelog with it, and then the local state describes
a cluster that no longer exists. Its checkpointed offsets point past the end of
brand-new topics, so the first fetch is out of range, and the assignor reports
every task as corrupted with `endOffsetSum=0` against a non-zero `offsetSum`.

Nothing in those messages mentions a volume, which is what makes this worth
recognising by shape: an offset that is *ahead* of a topic means state older than
the topic.

```shell
./src/kafka/streams-lab.sh reset stateful     # or whichever lab
```

`reset` rewinds the offsets, deletes the internal topics and removes the state
volume. `start-streams-cluster.sh` now does the volume half itself whenever it
recreates the brokers, since state is stale by definition at that point; it
leaves the volume alone under `--keep`, where the brokers were not recreated and
the two still agree.

**Nothing appears on `orders.enriched`.** The demo has to be producing orders. Check
that the full profile is up and that `checkout` is running; `./src/kafka/streams-lab.sh
peek orders 3` shows whether anything is arriving at all.

**A topic does not exist.** The demo's broker runs with
`auto.create.topics.enable=false` on purpose. Run `./src/kafka/streams-lab.sh
topics`. Kafka Streams' *internal* topics — repartition and changelog — are
exempt: they are created by the application's own admin client regardless of
that setting.

**The stateful lab fails at startup.** Almost always co-partitioning: `orders.enriched`
and `products` have different partition counts. The error names both topics.

**A windowed exercise prints nothing.** Stream time is not moving, because no
records are arriving, and with `STREAMS_LAB_SUPPRESS=true` nothing is emitted
until a window closes. Place an order, or turn suppression off.

**ksqlDB will not start.** On a single broker every internal topic has to ask
for one replica; the overlay sets `KSQL_KSQL_INTERNAL_TOPIC_REPLICAS` and the
two related settings for that reason. Removing them produces a failure that
mentions the command topic and not the replication factor.

**ksqlDB cannot read the `orders` topic.** It is protobuf with no schema
registry. Read `orders.enriched` instead, which the Streams half produces as
JSON.

**Switching labs seems to replay everything.** Each exercise has its own
`application.id`, so it has its own consumer group, its own offsets and its own
state. That is deliberate — switching exercises should not inherit another one's
position — and `auto.offset.reset=earliest` means a new one starts from the
beginning of the topic.

**Rerunning an exercise doubles its output.** Deleting the consumer group is not
a reset: the repartition topics keep everything the previous run wrote, so the
next run reads them *and* refills them. Measured here, the windowed join emitted
276 records for 129 line items after a group delete, and exactly 129 after
`streams-lab.sh reset windows`, which runs `kafka-streams-application-reset` and
deletes the internal topics as well.

**Every stateful exercise dies with an UnsatisfiedLinkError.** RocksDB's native
library needs `libstdc++.so.6`, which a musl base image does not have. The
stateless exercise has no state store and runs fine, so the image looks healthy
until the first `Materialized`. The lab's Dockerfile uses a glibc JRE for
exactly this reason.
