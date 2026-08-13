# RabbitMQ Order Pipeline

An order pipeline built to learn what RabbitMQ does differently from Kafka. The
domain is deliberately the same one the OpenTelemetry demo uses — an order is
placed, several independent services react to it — so the interesting differences
are all in the messaging, not the business logic.

```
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
        │           ────────────────▶│ notify           │ C#
        │                            └──────────────────┘
        │                                    │ reject
        │  ┌─────────────────────────────────┘
        ▼  ▼
  ╔═══════════════╗
  ║ orders.dead   ║──▶ orders.dead queue
  ╚═══════════════╝
```

Three languages, matching the demo's split: **Go** producer, **Kotlin** consumer,
**C#** consumer.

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

Management UI at <http://localhost:15672> (`demo` / `demo`); Prometheus metrics
at <http://localhost:15692/metrics>.

## What is different from Kafka

| | Kafka | RabbitMQ, here |
| --- | --- | --- |
| ack unit | offset commit, a batch at a time | one message at a time |
| reprocessing | rewind the offset | impossible — a read message is gone |
| routing | consumer filters what it fetched | broker routes by key into queues |
| retry | the application builds it | dead letter exchange plus TTL queues |
| ordering | per partition | per queue |
| durability | replication and in-sync replicas | quorum queues (Raft) |
| flow control | `max.poll.records` | `basic.qos` prefetch |
| retention | a log kept for a time or a size | none, the queue drains |

The one with the widest consequences is **reprocessing**. In Kafka a consumer
that mishandles a batch can have its offsets moved back. RabbitMQ has no log to
rewind, so anything that must not be lost has to be durable somewhere else before
it is published — which is why this project starts with an outbox rather than
adding one later.

## How the pieces work

### The outbox (why the producer never publishes from the request path)

`POST /orders` writes the order and its event to Postgres in one transaction and
returns `202`. A separate dispatcher claims unpublished rows
(`FOR UPDATE SKIP LOCKED`), publishes them, and only marks them published once the
broker confirms.

Publishing from the request path would leave two failure windows with no way back:
commit then crash before publishing (event lost forever, since there is no log to
replay), or publish then fail to commit (an event for an order that does not
exist). The outbox turns both into "the event is still in the table", so the worst
case is a **duplicate**, which the consumers are built to absorb.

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
no Kafka equivalent: adding a consumer that wants a subset is a binding, not code.

### The retry ladder

`accounting` talks to a database, so a failure there is often worth retrying.
On a retriable failure it publishes a copy to `accounting.retry.5s`, then `.30s`,
then `.5m`, carrying an `x-retry-attempt` header; each retry queue has a TTL and
dead letters into `accounting.redeliver`, which routes straight back into
`accounting`. After the last rung the message goes to `orders.dead`.

Three details that matter:

* **One queue per delay.** A single queue with mixed TTLs lets the message at the
  head hold back everything behind it until its own delay expires.
* **The ladder is per consumer.** Dead lettering back into the shared `orders`
  exchange would redeliver to every other consumer too, so each consumer has its
  own direct `*.redeliver` exchange.
* **Confirm the copy before acking the original.** Acking first would drop the
  order if the process died in between.

`notify` has no ladder on purpose — sending a notification twice is cheaper than
building the machinery — so it rejects a failure straight to the dead letter queue.

### Giving up

A body that is not an order will not become one on the next attempt, so both
consumers `basicReject` it without requeue. The queue's
`x-dead-letter-exchange` sends it to `orders.dead`, and the broker records the
reason in the `x-death` header:

```sh
docker compose --env-file .env exec rabbitmq \
  rabbitmqctl list_queues name messages
```

### Idempotency

The dispatcher can publish a batch twice if it crashes after the confirms but
before its transaction commits, and the retry ladder redelivers by design. So
`accounting` writes its entry and a `processed_message` row in one transaction and
skips anything it has already seen. At-least-once delivery plus a deduplicating
consumer is the shape almost every real system ends up with.

## Traps this project is built to avoid

Each of these is a default or a shortcut that works in a demo and bites in
production.

| Trap | What happens | What this project does |
| --- | --- | --- |
| `autoAck` / `no_ack=true` | the broker forgets the message before it is handled | manual ack everywhere |
| no `basic.qos` | one consumer is handed the whole queue and holds it in memory | `PREFETCH_COUNT`, default 20 |
| publish without confirms | a publish only means the bytes left the socket | confirm mode in the dispatcher |
| publish without `mandatory` | an unroutable message vanishes | return listener logs it |
| requeue on failure | a poison message spins at the head of the queue | reject without requeue |
| one retry queue, many TTLs | head-of-line blocking in the retry path | one queue per delay |
| dead letter back to the main exchange | every other consumer sees the retry | per consumer redeliver exchange |
| ack before republishing | the message is gone if the process dies in between | confirm, then ack |
| unbounded queues | a memory alarm blocks every publisher and the system stalls | see below |
| classic mirrored queues | removed in RabbitMQ 4 | quorum queues |
| sharing a channel between threads | channels are not thread safe | one channel per consumer |
| a bare trailing slash in the AMQP URL | the path is the vhost, so `.../` is the *empty* vhost; the Java client refuses to connect while Go and .NET quietly default to `/` | the vhost is spelled out as `/%2F` |
| assuming the client reconnects | the Java and .NET clients recover on their own, the Go one does not, so a publisher fails forever after one broker restart | the producer redials and re-declares |

## What is deliberately not here

* **Queue length limits.** `x-max-length` with `x-overflow=reject-publish` is what
  keeps a stuck consumer from turning into a broker-wide memory alarm. It is worth
  adding as an exercise, along with watching the alarm block publishers.
* **Prefetch tuning, priorities and single active consumer.** `basic.qos` is set
  but not tuned; comparing throughput and fairness at different values, and
  turning on single active consumer to get strict ordering, is the natural next
  step.
* **A cluster.** Everything is declared as a quorum queue, but there is one node,
  so nothing is actually replicated. Running three nodes and killing one is where
  quorum queues start earning their name.
* **Tracing.** The Kotlin consumer carries the OpenTelemetry Java agent (which
  instruments the AMQP client on its own) but the exporters are off, and the other
  two services are not instrumented. Wiring a collector and a trace backend, and
  propagating `traceparent` through AMQP headers, is a project of its own.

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

The last two traps in the table above were found by running that no-loss test, not
by reading the documentation.

## Layout

```
src/producer/       Go: HTTP API, outbox, topology, confirmed dispatcher
src/accounting/     Kotlin: retry ladder, idempotency, Postgres
src/notify/         C#: prefetch, manual ack, routing key driven behaviour
src/rabbitmq/       broker image with the Prometheus plugin enabled
src/postgres/       schema for orders, outbox, and consumer bookkeeping
test/               no-loss verification across a broker restart
```
