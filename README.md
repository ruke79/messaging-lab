# RabbitMQ Order Pipeline

> A Japanese translation is in [README.ja.md](README.ja.md). It was made from an
> earlier revision of this file, so where the two differ this one is current.

An order pipeline built to learn what RabbitMQ does differently from Kafka. The
domain is deliberately the same one the OpenTelemetry demo uses — an order is
placed, several independent services react to it — so the interesting
differences are all in the messaging, not the business logic.

The Kafka side of the same question is the
[`kafka-demo-test`](../../tree/kafka-demo-test) branch of this repository: the
same order domain on Kafka, packaged to apply onto a checkout of the
OpenTelemetry demo. The two branches share no history.

```text
   POST /orders
        │
        ▼
   ┌──────────┐  same transaction   ┌──────────────┐
   │ producer │────────────────────▶│ orders +     │
   │   (Go)   │                     │ outbox (pg)  │
   └────┬─────┘                     └──────────────┘
        │ dispatcher: publisher confirms
        ▼
  ╔═══════════════╗  order.#         ┌──────────────────┐
  ║ orders        ║─────────────────▶│ accounting       │ Kotlin
  ║ topic exchange║                  │ retry ladder     │──▶ postgres
  ╚═══════════════╝  order.placed.#  ├──────────────────┤
        │  │        ────────────────▶│ notify           │ C#
        │  │  order.#                └──────────────────┘
        │  └──────────▶ orders.stream  (kept, not consumed: make replay)
        │                                    │ reject
        │  ┌─────────────────────────────────┘
        ▼  ▼
  ╔═══════════════╗
  ║ orders.dead   ║──▶ orders.dead queue
  ╚═══════════════╝
```

Three languages, matching the demo's split: **Go** producer, **Kotlin**
consumer, **C#** consumer.

## Quick start

```sh
make build
make start

make place-order        # ordinary order    → accounting + notify
make place-high-value   # amount over 500   → routed as order.placed.high_value
make place-retrying     # fails twice       → walks the retry ladder, then succeeds
make place-poison       # unparseable       → rejected to the dead letter queue

make topology           # what the broker is routing right now
make counts             # orders recorded vs published vs persisted
make logs
make verify             # no-loss test across a broker restart
```

Flow control (below) has its own commands:

```sh
make start-scaled       # CONSUMER_REPLICAS of each consumer
make burst              # N=60 orders at once, so there is a backlog to spread
make distribution       # who did the work
make consumers          # how many consumers the broker considers active
make compare-prefetch   # what a large prefetch costs when a consumer is slow
make compare-priority   # needs NOTIFY_MAX_PRIORITY, see below
make reset-topology     # delete the queues so changed arguments apply
```

And so does the cluster:

```sh
make start-cluster      # three nodes
make cluster            # leaders, members, alarms
make kill-node          # NODE=rabbitmq2 to pick one
make revive-node
make alarm-on           # force a memory alarm, make alarm-off to clear it
make replay-dead        # shovel orders.dead back into a consumer
make grow-queues        # add missing members to under-replicated queues
make reliability        # reconcile every scenario, ORDERS= and DWELL= to taste
make stream             # what the stream holds
make replay FROM=first  # read it again, from anywhere
make compare-stream     # queue versus stream, end to end
make partition          # split the cluster with every node still running
make partition-status
make heal
make disk-alarm-on      # the other alarm, make disk-alarm-off to clear it

make start-traced       # adds Jaeger at http://localhost:16686
make trace ARGS=--longest
```

Management UI at <http://localhost:15672> (`demo` / `demo`); Prometheus metrics
at <http://localhost:15692/metrics>.

## What is different from Kafka

| | Kafka | RabbitMQ, here |
| --- | --- | --- |
| ack unit | offset commit, a batch at a time | one message at a time |
| reprocessing | rewind the offset | impossible from a queue — but a **stream** is a log, and can be re-read |
| routing | consumer filters what it fetched | broker routes by key into queues |
| retry | the application builds it | dead letter exchange plus TTL queues |
| ordering | per partition | per queue |
| durability | replication and in-sync replicas | quorum queues (Raft) |
| back pressure | per partition, and the producer gets an error | broker wide, and the publisher is told nothing |
| replaying failures | move the offset back | move the messages, with a shovel |
| flow control | `max.poll.records` | `basic.qos` prefetch |
| scaling a consumer out | bounded by the partition count | add replicas, the queue does not care |
| strict ordering while scaled | one consumer per partition | `x-single-active-consumer`, the rest stand by |
| retention | a log kept for a time or a size | none for a queue; a stream keeps by age and size |

The one with the widest consequences is **reprocessing**. In Kafka a consumer
that mishandles a batch can have its offsets moved back. A RabbitMQ *queue* has
no log to rewind, so anything that must not be lost has to be durable somewhere
else before it is published — which is why this project starts with an outbox
rather than adding one later.

RabbitMQ does have a log, though: a **stream**, added in the last section below.
It does not replace the queues and it does not make the outbox unnecessary, but
it is the one thing here that can be read twice.

## How the pieces work

### The outbox (why the producer never publishes from the request path)

`POST /orders` writes the order and its event to Postgres in one transaction and
returns `202`. A separate dispatcher claims unpublished rows (`FOR UPDATE SKIP
LOCKED`), publishes them, and only marks them published once the broker
confirms.

Publishing from the request path would leave two failure windows with no way
back: commit then crash before publishing (event lost forever, since there is no
log to replay), or publish then fail to commit (an event for an order that does
not exist). The outbox turns both into "the event is still in the table", so the
worst case is a **duplicate**, which the consumers are built to absorb.

### Publisher confirms and mandatory

The dispatcher puts its channel in confirm mode and waits for the whole batch
rather than one message at a time — waiting per message makes throughput a
function of the round trip. It also publishes with `mandatory` and logs returns,
because a routing key that matches no binding is otherwise discarded silently.
(`alternate-exchange` on the exchange is the server-side way to catch the same
thing.)

### Routing is the broker's job

The producer picks a routing key — `order.placed`, or `order.placed.high_value`
above `HIGH_VALUE_THRESHOLD` — and stops thinking about consumers. `accounting`
binds `order.#` and sees everything; `notify` binds `order.placed.#` and never
sees a cancellation. Neither one filters anything itself, which is the part with
no Kafka equivalent: adding a consumer that wants a subset is a binding, not
code.

### The retry ladder

`accounting` talks to a database, so a failure there is often worth retrying. On
a retriable failure it publishes a copy to `accounting.retry.5s`, then `.30s`,
then `.5m`, carrying an `x-retry-attempt` header; each retry queue has a TTL and
dead letters into `accounting.redeliver`, which routes straight back into
`accounting`. After the last rung the message goes to `orders.dead`.

Three details that matter:

* **One queue per delay.** A single queue with mixed TTLs lets the message at
  the head hold back everything behind it until its own delay expires.
* **The ladder is per consumer.** Dead lettering back into the shared `orders`
  exchange would redeliver to every other consumer too, so each consumer has its
  own direct `*.redeliver` exchange.
* **Confirm the copy before acking the original.** Acking first would drop the
  order if the process died in between.

`notify` has no ladder on purpose — sending a notification twice is cheaper than
building the machinery — so it rejects a failure straight to the dead letter
queue.

### Giving up

A body that is not an order will not become one on the next attempt, so both
consumers `basicReject` it without requeue. The queue's `x-dead-letter-exchange`
sends it to `orders.dead`, and the broker records the reason in the `x-death`
header:

```sh
docker compose --env-file .env exec rabbitmq \
  rabbitmqctl list_queues name messages
```

### Idempotency

The dispatcher can publish a batch twice if it crashes after the confirms but
before its transaction commits, and the retry ladder redelivers by design. So
`accounting` writes its entry and a `processed_message` row in one transaction
and skips anything it has already seen. At-least-once delivery plus a
deduplicating consumer is the shape almost every real system ends up with.

## Flow control

Four knobs, all of them worth understanding before reaching for a bigger broker.
Three are queue arguments, which means they are fixed when the queue is
declared: changing one in `.env` needs `make reset-topology` before it has any
effect.

### Prefetch

`basic.qos` bounds how many unacknowledged messages one consumer may hold.

The intuitive story about a large prefetch — one consumer grabs the whole queue
and starves its peers — turns out to be wrong. The broker rounds robin between
every consumer that still has credit, so three identical consumers split a burst
of 60 into 20/20/20 whether the prefetch is 1 or 60. Measured, both ways.

What a large prefetch actually costs is visible only when the consumers are
*not* equally fast. Prefetched messages are already committed to the consumer
holding them and cannot be handed to a peer that has gone idle.
`make compare-prefetch` runs three consumers at 50ms per order alongside one at
1000ms:

| prefetch | wall clock for 60 orders | orders on the slow consumer |
| --- | --- | --- |
| 1 | 3s | 1 |
| 60 | 16s | 15 |

Same work, five times as long, because a quarter of the burst was committed up
front to the consumer least able to handle it. This is the argument for a small
prefetch: it is what lets the broker rebalance late, when it knows who is busy.

### Competing consumers and single active consumer

Scaling a consumer out is `deploy.replicas` and nothing else — one queue,
several consumers, and the broker spreads the work. There is no partition count
to outgrow, which is the sharpest difference from Kafka here:
`CONSUMER_REPLICAS=30` needs no topology change at all.

The cost is ordering, since two consumers work on the same queue at once.
`x-single-active-consumer` buys it back: every replica subscribes, one is given
the work, and the rest wait. `make consumers` shows the broker's own view.

A burst of 60 across three replicas, same prefetch, only the argument differing:

| | replica 1 | replica 2 | replica 3 |
| --- | --- | --- | --- |
| competing (accounting) | 20 | 20 | 20 |
| single active (notify) | 60 | 0 | 0 |

Stopping the active one promotes another within a second or two and the next
burst lands entirely on it. So scaling out under this argument buys failover,
not throughput.

### Priority

`x-max-priority` makes a queue reorder what it holds; the producer sets priority
5 on high value orders. Two things to know before using it.

It is **classic queues only** — a quorum queue rejects `x-max-priority`
outright, so turning priority on costs the replication a quorum queue exists to
give. The project handles this by deriving the queue type from the argument
rather than letting the declare fail: `NOTIFY_MAX_PRIORITY` above 0 makes the
notify queue classic.

And it only reorders what is **still in the queue**. `make compare-priority`
publishes 20 ordinary orders followed by 5 high value ones:

| prefetch | positions the high value orders were handled at |
| --- | --- |
| 1 | 1–13, straight to the front |
| 25 | 24–28, dead last |

At prefetch 25 the consumer had already been handed everything, so priority had
nothing left to sort. Priority and a large prefetch are mutually exclusive.

### Bounded queues

An unbounded queue is how a stuck consumer becomes a broker-wide memory alarm
that blocks every publisher. `ACCOUNTING_MAX_LENGTH` sets `x-max-length`
together with `x-overflow=reject-publish`, so a full queue refuses the publish
instead of silently dropping the oldest message, which is what the default
`drop-head` does.

With the bound at 10 and accounting stopped, the pipeline behaves as intended:
the dispatcher's confirms come back negative, it logs
`broker refused …, a bounded queue is full`, and the rows stay in the outbox
until accounting is back. Nothing is lost, and the backlog is in Postgres where
there is room for it rather than in the broker.

Two things that only turned up by running it:

* **The bound is not exact on a quorum queue.** It is checked against committed
  state, so publishes already in flight are admitted regardless. One at a time a
  queue bounded at 10 settles at 11; a batch of 30 published before any confirm
  came back put all 30 in. A classic queue bounded at 2 admits exactly 2, a
  quorum queue admits 3. Treat `x-max-length` on a quorum queue as a bound plus
  whatever is in flight.
* **A refused batch is redelivered to the queues that accepted it.** One
  rejecting queue nacks the whole batch, and the dispatcher republishes all of
  it every poll, so an unbounded queue on the same routing key collects another
  copy each time. With 35 orders placed, `notify` held 120 messages within a
  minute and 335 by the time accounting was restarted. `accounting` deduplicates
  and so ends up correct; `notify` does not, and would have sent the same
  notification hundreds of times. Bounding one queue therefore turns duplicate
  delivery from a theoretical crash window into a steady stream — which is the
  practical argument for making a consumer idempotent whether or not its own
  queue is bounded.

## A cluster

One node makes a quorum queue a queue with extra bookkeeping. Three make it what
its name says.

```sh
make start-cluster                 # three nodes, same cookie, same conf.d drop-in
make cluster                       # leaders, members, alarms
./test/verify-node-loss.sh         # stop the leader mid-run and count
```

Nodes find each other with the `classic_config` peer discovery backend — the
node list is in `src/rabbitmq/cluster.conf` rather than in DNS or the Kubernetes
API — and they only talk to a peer presenting the same Erlang cookie. The
drop-in is mounted by the cluster overlay only, so a single node run does not
spend its startup waiting for peers that will never answer.

### Replication is not failover

A queue replicated three ways still becomes unreachable if the client only knows
the node that stopped. Each client expresses the fix differently, and none of
them does it by default:

| | how it takes a list |
| --- | --- |
| Go (`amqp091-go`) | nothing built in — `Broker.dialAny` tries the entries in turn |
| Java (`amqp-client`) | `newConnection(List<Address>)`, used on every recovery attempt |
| .NET (`RabbitMQ.Client`) | `CreateConnectionAsync(IList<AmqpTcpEndpoint>)` |

`RABBITMQ_URL` therefore takes a comma separated list in all three, which is the
only difference between the single node and the cluster configuration.

### Leaders concentrate unless told otherwise

A quorum queue's leader defaults to the node the declaring client is connected
to. Since one producer declares this whole topology, that put all seven leaders
on node 1: every write went through one process while the other two only
replicated. `x-queue-leader-locator: balanced` at declare time spreads them,
3/2/2 here.

### What a lost node actually costs

`./test/verify-node-loss.sh` stops the node **leading** the queues, not a
follower, in the middle of a hundred orders:

| | result |
| --- | --- |
| orders placed | 100 of 100 |
| left unpublished | 0 |
| accounting entries | 100 of 100 |
| duplicates | 0 |
| leaders afterwards | re-elected across the two survivors |

Nothing had to be done about it. Compare that with the single node no-loss test,
where stopping the broker left the producer stuck until it was taught to redial.

Stopping a **second** node is where it gets interesting. Two of three down means
no quorum, and the failure mode is not what a nack-shaped mental model expects:

```text
level=ERROR msg="outbox dispatch failed, will retry"
  error="waiting for confirm of dfb5b4b2…: context deadline exceeded"
```

The publish is neither confirmed nor rejected. The queue cannot commit, so the
broker says nothing at all, and a dispatcher waiting for confirms without a
timeout would wait for ever. `OUTBOX_CONFIRM_TIMEOUT` is what turns that into a
retry. The API kept returning `202` throughout, the events stayed in the outbox,
and about ten seconds after the second node came back the backlog drained on its
own.

### And the Go publisher, which has a different exposure

A publisher never acknowledges anything, so the stale-delivery-tag problem
cannot reach it. Its equivalent is the **publisher confirm**, whose tag is also
per channel and also restarts at 1 — so the question is what happens to confirms
that are outstanding when the channel dies.

The client answers it in `deferredConfirmations.Close()`: every pending
confirmation is resolved with `setAck(false)`. Not left hanging, and — the part
that matters — never resolved positively. The dispatcher returns on a negative
confirm *before* `MarkPublished`, so the transaction never commits and the rows
stay in the outbox to be published again. Duplicates are possible, loss is not.

Measured twice against a node kill aimed at the publisher's own node:

| | result |
| --- | --- |
| killed mid-burst | 97 orders accepted, 97 persisted, nothing left unpublished |
| killed under sustained load | 11,520 orders placed through the outage; after convergence, 0 unpublished and **0 orders without an accounting entry** |

What the check turned up was not a loss but a lie. The negative-confirm branch
reported `broker refused …, a bounded queue is full`, which is one of at least
two causes: a queue at `x-max-length` with `reject-publish` refuses the publish,
and a channel closing with publishes in flight produces exactly the same
negative confirmation. Someone debugging an outage would have gone looking for a
full queue. It now names both.

Worth being precise about what was *not* exercised: in practice a node dying
usually surfaces one step earlier, as the publish call itself failing (`the
channel closed, reconnecting`), because the window in which a publish succeeds
and its confirm is then orphaned is narrow. Repeated kills under load did not
land in it. The corrected message rests on the client's source rather than on
having caught it.

## Alarms, or why back pressure stops the world

RabbitMQ protects itself by refusing to accept more work, and it does so
broker-wide rather than per queue. `make alarm-on` drops the memory watermark to
0 to force it:

| | under a memory alarm |
| --- | --- |
| publishers | blocked — every connection on every node in the cluster |
| consumers | unaffected; both queues drained from 60 to 0 while the alarm was up |
| `list_connections state` | `blocking` for connections that publish, `blocked` for one already stopped |
| the client's view | a confirm that never arrives — the same symptom as no quorum |

That last row is the trap. A blocked publisher gets no error, so a memory alarm
and a broken quorum are indistinguishable from the client unless it listens for
`connection.blocked`, which is why the producer now does:

```text
level=WARN msg="the broker blocked this connection, publishes will not be
  confirmed until it clears" reason="low on memory"
```

An alarm raised on one node blocks publishers on all three. This is the part
with no Kafka equivalent: there, a broker under pressure slows down or rejects
the partitions it owns, and a producer sees an error per record. Here the whole
cluster stops accepting anything, and the only clue is a notification most
clients ignore.

## Replaying what was given up on

Dead lettering is only half of a strategy — something has to put the messages
back once the reason they failed is fixed. Kafka rewinds an offset; RabbitMQ has
to move the messages, and the tool for that is a **shovel**: a broker-side
consumer that reads a queue and publishes elsewhere, acknowledging as it goes.

```sh
make replay-dead                                  # into the accounting queue
DEST_QUEUE=notify make replay-dead                # into notify instead
ROUTING_KEY=order.placed make replay-dead         # through the orders exchange
```

`src-delete-after: queue-length` makes the shovel stop once it has drained what
was in the queue when it started, and clearing the parameter afterwards matters:
a terminated shovel is still *defined*, and would run again after a broker
restart.

### The replay that silently lost everything

The obvious version of this — shovel `orders.dead` back through the `orders`
exchange — deleted six messages and delivered none of them. The queue went from
6 to 0, no consumer saw anything, and nothing appeared anywhere else.

Dead lettering had rewritten the routing key to `dead.accounting`, and the
`orders` exchange binds `order.#` and `order.placed.#`. Neither matches, so
every replayed message was unroutable. `mandatory` would have caught that for
the dispatcher, but **a shovel has no mandatory flag**, so the messages were
dropped without a trace.

Two changes came out of it:

* The `orders` and `orders.dead` exchanges now carry
  `alternate-exchange: orders.unroutable`, the server-side version of
  `mandatory` that applies to every publisher rather than the ones that opted
  in. Re-running the same replay afterwards put the two messages in
  `orders.unroutable` instead of nowhere.
* Replays default to a **queue** destination rather than the exchange, since a
  single shovel can only set one routing key, and forcing one on a mixed queue
  would quietly turn a high value order into an ordinary one.

A replay that is meant to work does: seeding `orders.dead` with a valid order
and running `make replay-dead` put it through `accounting` and into Postgres —
`recorded order 6475b2b1… on attempt 0`.

## Reconciling, under a fault

The Kafka version of this check compares the records a producer acknowledged
against the records a consumer read back, because there the log *is* the ledger.
Nothing here plays that role, so the ledger has to be assembled: Postgres knows
what was accepted, what has been published and what was persisted; the broker
knows what is still queued, dead or unroutable. A scenario passes only when
those agree.

```sh
make reliability                                  # every scenario that applies
./test/reliability/run.sh --scenario quorum-loss --dwell 60
./test/reliability/run.sh --list
```

Each scenario places N orders, injects its fault a third of the way through,
holds it, repairs it, waits for convergence, and then checks five things:

* every order the API accepted is in the `orders` table — the `202` is only sent
  after the transaction that writes the order and its outbox row commits;
* the outbox drained to zero, so nothing was stranded;
* every order that could be handled was persisted exactly once;
* nothing ended up in `orders.unroutable`;
* a poison order was dead lettered by both consumers, twice, and by neither
  lost.

Two design points are worth more than the pass itself.

**The fault has to be held.** Placing 60 orders takes about a second, so a fault
injected a third of the way through and repaired at the end never overlaps
anything. `--dwell` keeps it in place, and the outbox is sampled throughout
rather than at the end, because the depth once a fault is over is zero however
badly it bit.

**A fault that does not bite is a failed test, not a pass.** `alarm` and
`quorum-loss` must strand at least one publish, and the harness fails if they
did not — otherwise the run proves only that the fault was repaired before it
mattered.

### Under-replication passes every message count

The check that earned its place is not about messages at all. Quorum queue
membership is fixed when the queue is declared, so a topology declared before
the cluster has finished forming gets queues with **one member each** — which
look like ordinary quorum queues, replicate nothing, and reconcile perfectly.
The harness therefore refuses to run at all while any queue has fewer members
than there are running nodes, and `make grow-queues` is the repair.

This was not hypothetical. `make start-cluster` produced exactly that, and
worse:

```text
rabbitmq  sees: rabbit@rabbitmq
rabbitmq2 sees: rabbit@rabbitmq2, rabbit@rabbitmq3
rabbitmq3 sees: rabbit@rabbitmq2, rabbit@rabbitmq3
```

Two clusters, three healthy containers, no complaint from anything. A node picks
its seed from the peers reachable *at that moment*, and the default budget for
finding one is ten tries half a second apart; node 2 could see node 3 but not
node 1, so it elected itself. Three settings fix it —
`target_cluster_size_hint = 3` makes a node wait for the others instead of
proceeding with whoever answered first (and also decides how many members a new
quorum queue starts with), plus a discovery retry budget of a minute rather than
five seconds. Three consecutive cold starts after that: three nodes, seven
queues, three members each.

The producer also waits for all three nodes to be healthy before declaring,
which costs a cold start with a node already down and is worth it: `depends_on`
is only evaluated by `up`, so a node lost while running is still a non-event.

### Two ways of counting deliveries, both wrong

`notify` keeps no records of its own, so the only evidence it did the work is a
count of deliveries — and two attempts at getting one failed for unrelated
reasons.

Grepping its logs looked fine and was not: the json-file driver rotates at 5MB,
so a delta taken as *total after minus total before* silently understates a busy
run once the earlier lines have gone. One scenario reported 20 deliveries for 60
orders that had demonstrably all been handled.

The broker's own per-queue counter replaced it and failed differently. It lives
on the node hosting the queue, so a restart or a leader move resets it, and the
harness reads whichever node answers first — so a before and an after can come
from different nodes. Deltas then land anywhere: negative, or positive but
understated (9 for a run that handled 60). Guarding against negatives was not
enough, because the understated case is positive.

So the delivery counts are now *reported* everywhere and *checked* only in the
scenarios that inject no fault. What stands in for them under a fault is
convergence: the notify queue reaching zero, which it cannot do unless a
consumer acknowledged every message. The lesson is not about RabbitMQ — it is
that a counter which resets under exactly the faults being tested is not a
measurement basis, and the durable ledger in Postgres is.

### Automatic recovery, and why the .NET consumer does not use it

Running the scenarios back to back stalled `notify` for good, and the cause
turned out to be the recovery feature meant to prevent exactly that.

The symptom first. After the cluster faults, three replicas each sat holding a
full prefetch window — 60 unacknowledged between them, with more queued behind —
while the broker reported all three consumers **active**, all three connections
`running`, and no alarm anywhere. The stuck messages were ordinary: a peek
showed a valid `order.placed`. Not one error line in any of the three logs, a
depth that did not move in twelve seconds, and a queue that drained the instant
the replicas were restarted. So the messages and the broker were fine and the
consumer process was not — while the Java consumer and the Go publisher
recovered from the same faults on their own.

Instrumenting the client's own connection events named the chain:

```text
warn: The connection closed: 320 CONNECTION_FORCED - broker forced connection closure
fail: Delivery 11 threw ...: AlreadyClosedException: Already closed ...
        at RabbitMQ.Client.Impl.RecoveryAwareChannel.BasicAckAsync
info: The connection recovered
```

A delivery that was in flight when the connection died carries a delivery tag
belonging to a channel that no longer exists. Acknowledging it either throws
`AlreadyClosedException`, as above, or — once recovery has completed — is
**discarded silently** as a tag from before the recovery. The measured
consequence: the consumer went on handling messages after recovery, 19 of them,
none of those acknowledgements took effect, the broker kept holding 20
deliveries as outstanding, and since a consumer is never sent more than
`prefetch` unacknowledged messages, delivery stopped for good.

The first guess was that an exception had escaped the async handler and killed
the client's dispatcher. That was wrong, and the instrumentation is what showed
it: those exceptions *were* caught and logged, and the consumer stalled anyway.

The fix is to stop relying on automatic recovery and own the reconnect, so each
connection is a **generation** with its own channel and its own consumer:

* a delivery can never span a generation — whatever is in flight dies with its
  channel, the broker requeues it, and the next generation gets it again with
  tags belonging to the channel that will acknowledge them;
* the channel is passed into the handler rather than captured, so an
  acknowledgement can never reach a later generation's channel;
* settling on a channel that has already closed is skipped and logged rather
  than attempted, because the broker has already requeued that message.

It is what the Go publisher in this project already does, for the same
underlying reason.

### The same rule in the Java client, and why it survives it

The obvious next question is whether `accounting` has the same problem, and the
answer is that it has the same *rule* and not the same outcome.

Decompiling the Java client shows `RecoveryAwareChannelN.basicAck` doing exactly
what the .NET one does — computing `deliveryTag - activeDeliveryTagOffset` and
**returning silently** when the result is not positive, so an acknowledgement
for a pre-recovery tag is dropped without an error. What the same class also
does, and what makes the difference, is `processDelivery` → `offsetDeliveryTag`:
it shifts every *incoming* delivery tag up by that same offset before the
application sees it. Post-recovery deliveries therefore land above the offset
and acknowledge normally; only genuinely stale tags are discarded. The .NET
client shares the drop and, by measurement, not the compensation.

Measured the same way, with the fault aimed at the node `accounting` was
actually connected to — the first attempt proved nothing because it stopped two
*other* nodes and the client never lost its connection at all:

```text
connection lost: CONNECTION_FORCED - broker forced connection closure
recovering the connection
connection recovered; anything in flight will be redelivered
skipping abedcb49-… for order 4c9aab1f-…, already recorded
skipping 49db08d0-… for order 1a708d9d-…, already recorded
```

Twenty unacknowledged deliveries at the moment of the outage, and afterwards the
queue drained to zero with 35 more orders recorded. No stall.

Three things are worth taking from that:

* **Correct here does not mean correct in general.** The deliveries in flight
  were requeued by the broker and handled a second time — guaranteed, not merely
  possible. `accounting` is right about it only because `processed_message`
  makes handling one twice a no-op. A Java consumer without that would
  double-count on every recovery.
* **Java at least complains.** Acknowledging on a channel that is already closed
  throws `AlreadyClosedException` there, which the client routes to its
  exception handler and logs. The .NET equivalent was silent, which is why it
  took instrumentation to find.
* **Blocking the delivery callback delays recovery.** With a two second sleep
  per message the client logged
  `Consumer dispatcher for channel didn't shutdown after waiting for 10000 ms` —
  it waits ten seconds for the dispatcher and then gives up. Harmless with
  `PROCESSING_DELAY_MS` at its default of 0, and a reason not to do real work in
  the callback.

Both consumers now log connection loss and recovery, which is the part neither
of them had: the .NET one because it needed proving, the Java one because "it
recovers" is a claim worth being able to check rather than assume.

Verified by re-running the fault that caused the stall — two of three nodes
stopped while a replica held twenty unacknowledged messages. Before: frozen at
20 unacknowledged indefinitely. After: `51 → 36 → 21 → 6 → 0` as the nodes came
back, the requeued deliveries logged as skipped, and 180 orders reconciling
against 180 accounting entries with nothing left unpublished.

## Both alarms, and what they share

Chapter six raised a memory alarm; the other one behaves the same way, which is
worth knowing precisely because it is boring.

```sh
make disk-alarm-on      # LIMIT=100GB, i.e. more free space than the disk has
make disk-alarm-off
```

Setting the required free space above what the disk actually has raises the
alarm immediately, without filling anything. What follows is identical to the
memory case in every observable way: publishers blocked cluster-wide, consumers
unaffected — 20 messages drained to zero with the alarm still up — and the same
nothing from the client except the notification the producer now listens for.
Only the reason differs:

```text
level=WARN msg="the broker blocked this connection, publishes will not be
  confirmed until it clears" reason="low on disk"
```

That single word is the entire difference between the two, which is an argument
for logging `connection.blocked` rather than inferring the cause from what the
broker is short of.

## Tracing, and what an outbox does to it

```sh
make start-traced                       # adds Jaeger; open http://localhost:16686
make place-retrying && make trace ARGS=--longest
```

Jaeger takes OTLP directly, so there is no collector: in production that is
where sampling, batching and redaction belong, but here it would be a hop that
demonstrates nothing. The three services get there differently, which is the
interesting part — the Java agent instruments its RabbitMQ client without being
asked, the Go and .NET sides do it by hand.

**The outbox breaks the usual assumption.** Normally a publish happens inside
the request that caused it, so the trace context is simply in scope. Here the
request has long returned by the time the dispatcher publishes, so the context
cannot be held in memory: it is written into the outbox row alongside the event
and read back at publish time. Without that, every order would be two unrelated
traces — one for the HTTP request, one starting at the broker.

One `make place-retrying`, printed by `make trace ARGS=--longest`:

```text
trace 732637b22c5a0560  18 spans
  producer     POST /orders                       +       0ms      3.4ms
    producer     publish order.placed             +     113ms      0.0ms
      notify     consume order.placed             +     193ms      0.5ms
      accounting accounting process               +     694ms     17.4ms
        accounting <default> publish              +     705ms      3.8ms
          accounting accounting process           +    5716ms      7.1ms
            accounting <default> publish          +    5718ms      0.6ms
              accounting accounting process       +   35725ms      5.5ms
                accounting INSERT accounting_entry +  35727ms      0.5ms
                accounting basic.ack              +   35729ms      0.2ms
```

Four things are legible there that no log makes obvious:

* **The retry ladder is the gaps.** `+5716ms` and `+35725ms` are the 5s and 30s
  TTLs, visible as time in which nothing happened rather than as a pair of log
  lines an hour apart in a file.
* **The outbox's latency has a number.** 113ms from accepting the order to
  publishing it is the dispatcher's poll interval, and it is the price of never
  publishing from the request path.
* **`Channel.waitForConfirmsOrDie` before each `basic.ack`** is the "confirm the
  copy before acknowledging the original" rule, showing up as a span rather than
  as a claim in this file.
* **Giving up looks different.** A poison order's trace is five spans ending in
  `basic.reject`, with no ladder at all.

Two configuration traps, both silent:

* The .NET exporter defaults to **gRPC**. Pointed at an OTLP/HTTP endpoint it
  exports nothing and says nothing, so
  `OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf` is not optional. The symptom is a
  service simply missing from the trace.
* A propagator that is never set defaults to **none** in the Go SDK, and then
  the context is injected nowhere. Everything still works, every service reports
  spans, and every consumer starts its own trace.

## A partition, where nothing stops

Stopping a node is agreed on by everyone: the others see it go and carry on. A
partition is the case where every node is running, every node believes it is
fine, and each side can only see itself — so both sides may decide they are the
cluster. `cluster_partition_handling = autoheal` has been configured here since
the cluster was built and had never once been exercised.

```sh
make partition          # node 1 on one side, nodes 2 and 3 on the other
make partition-status
make heal
./test/reliability/run.sh --scenario partition --dwell 75
```

The split is made with `iptables` inside each container's network namespace,
blocking only the clustering port (25672) and epmd (4369). AMQP is left alone
deliberately: clients can still reach every node, which is what makes this a
partition rather than an outage.

### What each side could see, and do

| | minority (node 1) | majority (nodes 2 and 3) |
| --- | --- | --- |
| `cluster_status` | itself only | each other only |
| `Network Partitions` | **(none)** | **(none)** |
| client connections | 0 | all six consumers, and the producer |
| `list_queues` | returns nothing | normal |
| publishing a message | **hung; killed at 30s** | `{"routed":true}` |

Three things there are worth more than the pass:

* **You cannot tell a partition from an outage by looking at one side.** Each
  side reports the others as simply not running, and `Network Partitions` says
  `(none)` on both — the partition is only *recorded* once the sides meet again.
  Detection is not instant either: the Erlang tick timeout means a cut link goes
  unnoticed for up to a minute, and the first attempt at this test looked like
  it had failed when it had only not been noticed yet.
* **The minority hangs rather than refuses.** A publish through the isolated
  node was still waiting when it was killed at thirty seconds; the identical
  publish through the majority returned immediately. That is the same signature
  as a lost quorum and as a memory alarm — this project's third instance of "the
  failure is silence".
* **The clients sorted themselves out.** Every consumer and the producer ended
  up on the majority side without intervention, because each was given the whole
  node list. The pipeline kept working through a split brain, which is the
  payoff for that one configuration decision.

### What autoheal actually does

Healing the link is where it acts, and the log is blunt about it:

```text
* Winner:     rabbit@rabbitmq2
* Losers:     [rabbit@rabbitmq,rabbit@rabbitmq3]
Autoheal: we were selected to restart; winner is rabbit@rabbitmq2
Mnesia(rabbit@rabbitmq): ** ERROR ** mnesia_event got {inconsistent_database,
                                     starting_partitioned_network, ...}
```

Note the losers. `rabbit@rabbitmq3` was on the **majority** side and was
restarted anyway: autoheal picks a single winning *node* and restarts every
other node in the cluster, not the minority side. Surviving the partition does
not protect a node from the recovery. On a cluster carrying real traffic that is
a much bigger event than the partition was, and it is the argument for
`pause_minority` instead — which stops the minority immediately rather than
letting both sides run and sorting it out afterwards.

Reconciled through all of it, with the fault held for 75 seconds: 60 orders
accepted, 60 recorded, 60 persisted, nothing stranded at the end and nothing
unroutable. At the peak 54 of them were waiting in the outbox, so the fault did
bite. Convergence took 115 seconds, most of which was the nodes autoheal had
restarted coming back.

## A stream, which can be read twice

Every order is routed into `orders.stream` as well as into the two queues.
Nothing about publishing changes — the producer does not know it exists — but
the same records are now kept rather than consumed.

```sh
make stream                     # how many records it holds
make replay FROM=first COUNT=10
make replay FROM=last
make replay FROM=42
make replay FROM=10m            # or an RFC3339 timestamp
make compare-stream             # the whole contrast, end to end
```

`make compare-stream` places orders, waits for `accounting` to drain its queue,
and then shows both sides:

```text
accounting queue 0    <- consuming emptied it
orders.stream    20   <- consuming did not touch it
```

The queue is not merely empty, it is *unreadable*: there is no offset to go back
to, at any price. The stream hands the same twenty records to anyone who asks,
from wherever they ask, as many times as they ask — reading `first`, then offset
`2`, then `1m` ago, then `first` again, all returning what they should and none
of them disturbing the others.

### What a stream is not

It is a log bolted onto a broker whose whole model is queues, and the seams
show:

* **Retention is the only way records leave.** Consuming does not remove
  anything, so a stream without `x-max-age` or `x-max-length-bytes` grows until
  the disk does not. Both bounds trim the *oldest* end, and segments are the
  unit: nothing is dropped until a whole segment falls outside the bound.
* **`first` means the oldest still retained, not the beginning.** With the
  stream bounded to 30 KB and 360 orders published through it, it held 117 — and
  `-from first` started at offset **252**. Offsets 0 to 251 are gone.
* **A truncated offset is not an error.** Asking for offset `5`, or for `2h` ago
  when nothing that old survives, silently starts at the oldest retained record
  instead. A consumer that falls behind the retention window therefore resumes
  with a gap and is never told — the same hazard as Kafka's `auto.offset.reset`,
  with no setting to make it loud.
* **A consumer must set a prefetch**, and this one is at least loud:
  `PRECONDITION_FAILED - consumer prefetch count is not set for stream queue`. A
  queue can guess how much to hand out because delivery removes it; a stream
  cannot, because nothing is ever removed.
* **Acknowledging is flow control, not bookkeeping.** It moves the credit window
  and remembers nothing, so an AMQP 0.9.1 consumer that wants to resume where it
  stopped has to store the offset itself. Server-side offset tracking is a
  feature of the dedicated stream protocol on port 5552, not of the AMQP
  interface used here.
* **None of the queue machinery applies.** No dead lettering, no per-message
  rejection, no retry ladder, no priorities. A stream is a place to read from,
  not a place to fail into.

So the outbox stays exactly as it was. A stream is a replayable *copy* of what
happened, which is a different job from making sure the event was published at
all.

## Traps this project is built to avoid

Each of these is a default or a shortcut that works in a demo and bites in
production.

| Trap | What happens | What this project does |
| --- | --- | --- |
| `autoAck` / `no_ack=true` | the broker forgets the message before it is handled | manual ack everywhere |
| no `basic.qos` | every message the broker has is committed to a consumer's memory, and none of it can be rebalanced to an idle peer | `PREFETCH_COUNT`, default 20 |
| publish without confirms | a publish only means the bytes left the socket | confirm mode in the dispatcher |
| publish without `mandatory` | an unroutable message vanishes | return listener logs it |
| requeue on failure | a poison message spins at the head of the queue | reject without requeue |
| one retry queue, many TTLs | head-of-line blocking in the retry path | one queue per delay |
| dead letter back to the main exchange | every other consumer sees the retry | per consumer redeliver exchange |
| ack before republishing | the message is gone if the process dies in between | confirm, then ack |
| unbounded queues | a memory alarm blocks every publisher and the system stalls | `x-max-length`, opt in per queue |
| `x-overflow` left at its default | `drop-head` discards the oldest message to make room, which is silent loss | `reject-publish`, so the producer is told |
| trusting `x-max-length` on a quorum queue | it is checked against committed state, so a batch in flight goes in over the bound | the outbox absorbs the overshoot |
| a large prefetch on a priority queue | priority reorders the queue, and a large prefetch means the queue is empty | the two are documented as exclusive |
| changing a queue argument in place | the declare fails with `PRECONDITION_FAILED` and the service crash loops | `make reset-topology` deletes them first |
| a one-off `VAR=x docker compose up` | it applies to that container only, and is silently lost the next time compose recreates it | the switches live in `.env` |
| replicating a queue but giving the client one address | the queue survives the node the client cannot do without | every client takes the whole node list |
| letting leaders default | all of them land on the node the declaring client used, so one node takes every write | `x-queue-leader-locator: balanced` |
| waiting for a confirm with no timeout | a queue with no quorum, and a blocked publisher, both answer nothing at all | `OUTBOX_CONFIRM_TIMEOUT`, and `connection.blocked` is logged |
| ignoring `connection.blocked` | an alarm looks exactly like a hang, so the cause is invisible | the producer logs the block and its reason |
| shovelling a dead letter back through its original exchange | dead lettering rewrote the routing key, and a shovel has no `mandatory`, so unroutable replays vanish | `alternate-exchange` on `orders`, and replays default to a queue |
| leaving a finished shovel defined | a terminated shovel runs again on the next broker restart | the parameter is cleared, not just stopped |
| starting a cluster and its clients together | queue membership is fixed at declare time, so the queues come out with one replica and look perfectly normal | the producer waits for every node, and the harness refuses to run under-replicated |
| the default peer discovery budget | ten tries half a second apart is not enough for a cold start, and the nodes form more than one cluster without complaining | `target_cluster_size_hint` plus a retry budget of a minute |
| `docker kill` to simulate a crash | it goes through the same daemon path as `docker stop`, so `restart: unless-stopped` leaves the container down | the fault injector starts the victim again itself |
| trusting the .NET client's automatic recovery with a consumer | an acknowledgement for a delivery that predates the recovery is discarded silently, so the broker holds the prefetch window for ever and delivery stops | the consumer owns its reconnect, one generation per connection |
| assuming the Java client's recovery is free | it survives a recovery, but the deliveries in flight are requeued and handled again — every time | the consumer deduplicates, and says so when it skips |
| aiming a recovery test at the wrong node | stopping nodes the client is not connected to never closes its connection, so the test passes without exercising anything | the node hosting the client's own connection is the one to stop |
| naming one cause for a negative confirm | a full bounded queue and a channel that closed mid-publish arrive identically, and blaming the queue sends the reader after the wrong fault | the message names both |
| an unbounded stream | consuming never removes a record, so a stream with no retention grows until the disk is full | `x-max-age` and `x-max-length-bytes`, both set |
| reading a stream from `first` and assuming it is the beginning | it is the oldest record still retained, and a truncated offset or timestamp starts there too, without an error | the gap is documented and the retention bounds are explicit |
| deleting a queue and expecting its consumers back | the subscriptions went with the queue, and recovery does not re-subscribe because the producer owns the topology | `reset-topology` recreates the consumers as well |
| reading one side of a partition | each side reports the others as *down* and no partition at all, so it is indistinguishable from an outage until the sides meet again | both sides are checked, and the tick timeout is accounted for |
| assuming autoheal only restarts the minority | it picks one winning node and restarts every other node, including ones that never lost quorum | documented, with `pause_minority` named as the alternative |
| `iptables -s` on the OUTPUT chain | source there is the local node, so a rule pair written symmetrically silently leaves outbound traffic flowing | `-s` on INPUT, `-d` on OUTPUT |
| publishing from an outbox and expecting one trace | the request that caused the publish returned long before it, so there is no context in scope to continue | the traceparent travels in the outbox row |
| the .NET OTLP exporter against an HTTP endpoint | it defaults to gRPC, exports nothing and reports nothing; the service is just absent from every trace | `OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf` |
| leaving the Go propagator unset | it defaults to none, so context is injected nowhere and each consumer starts its own trace while everything still appears to work | the propagator is set explicitly |
| classic mirrored queues | removed in RabbitMQ 4 | quorum queues |
| sharing a channel between threads | channels are not thread safe | one channel per consumer |
| a bare trailing slash in the AMQP URL | the path is the vhost, so `.../` is the *empty* vhost; the Java client refuses to connect while Go and .NET quietly default to `/` | the vhost is spelled out as `/%2F` |
| assuming the client reconnects | the Java and .NET clients recover on their own, the Go one does not, so a publisher fails forever after one broker restart | the producer redials and re-declares |

## What is deliberately not here

* **A collector.** Traces go straight to Jaeger. Sampling, batching, redaction
  and fanning out to more than one backend are what a collector is for, and none
  of them would show anything the overlay does not.
* **Metrics and logs.** Only traces are exported. The broker's Prometheus
  endpoint is enabled and unscraped, which is the obvious next thing.

## Verified behaviour

Each of these was run against the stack, not just reasoned about:

| Check | Result |
| --- | --- |
| topology | 6 quorum queues; `orders → order.# → accounting` and `orders → order.placed.# → notify` |
| routing | an order of 42 reaches notify as email, one of 9000 as a phone call |
| durability | orders published while accounting was down were waiting for it on restart |
| retry ladder | attempt 0 failed, retried after exactly 5s, failed, retried after 30s, succeeded on attempt 2 |
| giving up | an unparseable order was rejected by both consumers and arrived twice in `orders.dead`, with `x-death` naming the queue and `reason=rejected` |
| no loss | 100 orders placed while the broker was stopped and started mid-run: 100 recorded, 0 left unpublished, 100 persisted |
| competing consumers | a burst of 60 split 20/20/20 across three accounting replicas, and again across three notify replicas |
| single active consumer | the same burst went 60/0/0; the broker reported 1 of 3 consumers active; stopping it promoted another, which took the next burst whole |
| prefetch | 60 orders with one slow consumer took 3s at prefetch 1 and 16s at prefetch 60, the slow one going from 1 order to 15 |
| priority | 5 high value orders published last were handled first at prefetch 1, and last of all at prefetch 25 |
| bounded queue | with `x-max-length=10` and accounting stopped, the dispatcher was refused, retried, and left the events in the outbox; restarting accounting drained the queue and cleared the outbox to 0 |
| quorum bound is soft | bounded at 10, one publish at a time settles at 11; a batch of 30 in flight all went in |
| cluster | three nodes formed on first start; all 7 queues replicated to 3 members; leaders 3/2/2 with `balanced` |
| leader loss | the node leading the queues stopped mid-run: 100 of 100 orders, 0 unpublished, 0 duplicates, leaders re-elected |
| quorum loss | two of three down: publishes stopped being confirmed rather than being refused, the outbox held them, and the backlog drained ~10s after the node returned |
| node rejoin | a returning node was back to a member of all 7 queues without intervention |
| memory alarm | publishers blocked cluster-wide on a one-node alarm while consumers drained 60 messages to 0; the producer logged `reason="low on memory"` |
| shovel replay | a valid order seeded into `orders.dead` was replayed into `accounting` and recorded in Postgres |
| unroutable replay | shovelling dead letters through their original exchange lost 6 of 6 silently; with the alternate exchange the same replay landed 2 of 2 in `orders.unroutable` |
| .NET consumer recovery | the fault that stalled it permanently now drains: 51 → 36 → 21 → 6 → 0 with 180 orders and 180 accounting entries, nothing unpublished |
| reconciliation | all seven scenarios pass together: 60 orders each, every one recorded and persisted, nothing stranded, nothing unroutable |
| stream vs queue | after accounting drained its queue to 0 the stream still held all 20 records, and the same three were re-read from `first`, from offset `2` and from `1m` ago without disturbing each other |
| stream retention | bounded to 30 KB, 360 orders published: 117 retained and `first` starting at offset 252, with offset `5` and `2h` ago both silently starting there too |
| stream prefetch | a consumer without one is refused: `PRECONDITION_FAILED - consumer prefetch count is not set for stream queue` |
| partition | cluster split with every node running: the minority served nobody and its publishes hung, the majority carried on, all clients moved themselves to it, and 60 of 60 orders reconciled with 54 stranded at the peak |
| autoheal | winner `rabbit@rabbitmq2`, losers `[rabbit@rabbitmq, rabbit@rabbitmq3]` — including a node from the majority side — and a full cluster again 115s later |
| disk alarm | identical to the memory alarm: publishers blocked, 20 messages drained to zero while it was up, and only `reason="low on disk"` to tell them apart |
| tracing | one order is one trace across Go, Kotlin and C#; a retrying order is 18 spans whose gaps are exactly the 5s and 30s rungs; a poison order is 5 spans ending in `basic.reject` |
| Java consumer recovery | the same fault aimed at accounting's own node: 20 unacknowledged at the outage, queue back to zero afterwards, 35 orders recorded, and the requeued deliveries visible as `already recorded` skips |
| Go publisher confirms | the publisher's node killed under sustained load: 11,520 orders through the outage, 0 unpublished afterwards and no order missing its accounting entry |

Most of the traps in the table above were found by running these tests, not by
reading the documentation — including the two that contradict the obvious
expectation: prefetch does not make one consumer hoard a queue, and
`x-max-length` on a quorum queue is not a hard bound.

## Layout

```text
src/producer/       Go: HTTP API, outbox, topology, confirmed dispatcher
src/accounting/     Kotlin: retry ladder, idempotency, Postgres
src/notify/         C#: prefetch, manual ack, routing key driven behaviour
src/rabbitmq/       broker image with the Prometheus plugin enabled
src/postgres/       schema for orders, outbox, and consumer bookkeeping
test/               no-loss, node loss, partition, prefetch, priority, replay, stream, traces
compose.scale.yaml      replicas of each consumer
compose.straggler.yaml  one deliberately slow consumer, for the prefetch test
compose.cluster.yaml    three broker nodes, and the clients pointed at all of them
```
