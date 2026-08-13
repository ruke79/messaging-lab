// SPDX-License-Identifier: Apache-2.0
package main

import (
	"fmt"
	"os"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Consumer describes one reader of the orders exchange. Unlike a Kafka consumer
// group, which filters records itself, each of these gets a queue that the broker
// routes into, so the binding pattern decides what it ever sees.
type Consumer struct {
	Name    string
	Pattern string
	// Backoff is the retry ladder. A consumer with no ladder rejects a failed
	// message straight to the dead letter exchange instead of retrying it.
	Backoff []time.Duration

	// The rest are the flow control knobs, all of them queue arguments, which
	// means changing one needs the queue deleted first. See `make reset-topology`.

	// MaxLength bounds the queue. Paired with reject-publish it turns a backlog
	// into a negative confirm at the producer instead of growth in the broker.
	MaxLength int
	// MaxPriority enables priority ordering, which only classic queues support.
	MaxPriority int
	// SingleActiveConsumer hands the queue to one consumer at a time, so scaling
	// out buys failover rather than throughput, and order is preserved.
	SingleActiveConsumer bool
}

func consumers() []Consumer {
	return []Consumer{
		{
			Name:    "accounting",
			Pattern: "order.#",
			Backoff: []time.Duration{5 * time.Second, 30 * time.Second, 5 * time.Minute},
			// Left unbounded by default; set it to watch the producer be told to stop.
			MaxLength: envInt("ACCOUNTING_MAX_LENGTH", 0),
		},
		{
			Name:                 "notify",
			Pattern:              "order.placed.#",
			MaxPriority:          envInt("NOTIFY_MAX_PRIORITY", 0),
			SingleActiveConsumer: strings.EqualFold(os.Getenv("NOTIFY_SINGLE_ACTIVE_CONSUMER"), "true"),
		},
	}
}

// RedeliverExchange is the direct exchange a retry queue dead letters into. It is
// per consumer on purpose: dead lettering back into the shared orders exchange
// would redeliver the message to every other consumer as well.
func (c Consumer) RedeliverExchange() string { return c.Name + ".redeliver" }

func (c Consumer) RetryQueue(attempt int) string {
	return fmt.Sprintf("%s.retry.%s", c.Name, shortDuration(c.Backoff[attempt]))
}

// QueueType is classic only when something is asked for that quorum queues cannot
// do. Priority is that something: the broker rejects x-max-priority on a quorum
// queue outright, so priority ordering costs the replication a quorum queue gives.
func (c Consumer) QueueType() string {
	if c.MaxPriority > 0 {
		return "classic"
	}
	return "quorum"
}

func shortDuration(d time.Duration) string {
	switch {
	case d >= time.Minute:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	default:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	}
}

// quorumArgs are the arguments every queue in this project starts from.
//
// A quorum queue's leader defaults to the node the declaring client is connected
// to, which on a cluster means one node leading everything and the other two only
// replicating: every write goes through the same process. balanced spreads the
// leaders instead, and it has to be set at declare time like the rest of them.
func quorumArgs() amqp.Table {
	return amqp.Table{
		"x-queue-type":           "quorum",
		"x-queue-leader-locator": "balanced",
	}
}

// UnroutableExchange catches what the orders exchange could not route, so that a
// routing key matching no binding is a message in a queue rather than nothing at
// all.
const UnroutableExchange = "orders.unroutable"

func declareUnroutable(ch *amqp.Channel) error {
	// Fanout, not topic: it has one queue and there is nothing to route on. The
	// message that arrives here is by definition one whose key matched nothing.
	if err := ch.ExchangeDeclare(UnroutableExchange, amqp.ExchangeFanout, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare exchange %s: %w", UnroutableExchange, err)
	}
	if _, err := ch.QueueDeclare(UnroutableExchange, true, false, false, false, quorumArgs()); err != nil {
		return fmt.Errorf("declare queue %s: %w", UnroutableExchange, err)
	}
	if err := ch.QueueBind(UnroutableExchange, "", UnroutableExchange, false, nil); err != nil {
		return fmt.Errorf("bind queue %s: %w", UnroutableExchange, err)
	}
	return nil
}

// StreamQueue is the same order events again, kept instead of consumed.
//
// This is the one RabbitMQ feature that answers the row this project keeps coming
// back to: a queue has no log to rewind, so an event that was read is gone. A stream
// is an append only log. Reading it does not remove anything, several consumers can
// read the same records independently, and a consumer says where to start rather than
// being handed whatever is at the head.
const StreamQueue = "orders.stream"

func declareStream(ch *amqp.Channel, ordersExchange string) error {
	// A stream is declared as a queue with a different type, and it binds to the same
	// exchange with the same pattern accounting uses. Nothing about publishing changes:
	// the producer does not know this exists.
	args := amqp.Table{
		"x-queue-type": "stream",
		// Retention is the only way data leaves a stream -- consuming certainly does
		// not -- so a stream without limits grows until the disk does not. Both are
		// bounds on the oldest end: the newest records are never the ones dropped.
		"x-max-age":                       envOr("STREAM_MAX_AGE", "1h"),
		"x-max-length-bytes":              int64(envInt("STREAM_MAX_BYTES", 100*1024*1024)),
		"x-stream-max-segment-size-bytes": int64(envInt("STREAM_SEGMENT_BYTES", 10*1024*1024)),
	}
	if _, err := ch.QueueDeclare(StreamQueue, true, false, false, false, args); err != nil {
		return fmt.Errorf("declare stream %s: %w", StreamQueue, err)
	}
	if err := ch.QueueBind(StreamQueue, "order.#", ordersExchange, false, nil); err != nil {
		return fmt.Errorf("bind stream %s: %w", StreamQueue, err)
	}
	return nil
}

// DeclareTopology is idempotent, so every service can call it on startup and none
// of them has to assume another one got there first.
func DeclareTopology(ch *amqp.Channel, ordersExchange, deadExchange string) error {
	if err := declareUnroutable(ch); err != nil {
		return err
	}

	for _, exchange := range []string{ordersExchange, deadExchange} {
		// An unroutable publish is discarded, and a shovel has no mandatory flag to
		// ask otherwise, so replaying a dead letter through here would lose it
		// silently. An alternate exchange is the server side version of mandatory and
		// applies to every publisher rather than only the ones that opted in.
		args := amqp.Table{"alternate-exchange": UnroutableExchange}
		if err := ch.ExchangeDeclare(exchange, amqp.ExchangeTopic, true, false, false, false, args); err != nil {
			return fmt.Errorf("declare exchange %s (exchange arguments are fixed at declare time, see make reset-topology): %w",
				exchange, err)
		}
	}

	// Everything that is given up on lands in one queue, tagged by which consumer
	// gave up, so there is a single place to look and to replay from.
	if _, err := ch.QueueDeclare(deadExchange, true, false, false, false, quorumArgs()); err != nil {
		return fmt.Errorf("declare queue %s: %w", deadExchange, err)
	}
	if err := ch.QueueBind(deadExchange, "#", deadExchange, false, nil); err != nil {
		return fmt.Errorf("bind queue %s: %w", deadExchange, err)
	}

	for _, consumer := range consumers() {
		if err := declareConsumer(ch, consumer, ordersExchange, deadExchange); err != nil {
			return err
		}
	}

	return declareStream(ch, ordersExchange)
}

func declareConsumer(ch *amqp.Channel, consumer Consumer, ordersExchange, deadExchange string) error {
	if err := ch.ExchangeDeclare(consumer.RedeliverExchange(), amqp.ExchangeDirect, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare exchange %s: %w", consumer.RedeliverExchange(), err)
	}

	// A rejected message goes to the dead letter exchange rather than back onto the
	// queue, so a message nothing can handle cannot spin in front of the rest.
	args := quorumArgs()
	args["x-queue-type"] = consumer.QueueType()
	args["x-dead-letter-exchange"] = deadExchange
	args["x-dead-letter-routing-key"] = "dead." + consumer.Name
	if consumer.MaxLength > 0 {
		args["x-max-length"] = int32(consumer.MaxLength)
		// Without this the broker drops the oldest message to make room, which is
		// silent loss. Refusing the publish pushes the problem back to the producer,
		// which still has the event in its outbox.
		args["x-overflow"] = "reject-publish"
	}
	if consumer.MaxPriority > 0 {
		args["x-max-priority"] = int32(consumer.MaxPriority)
	}
	if consumer.SingleActiveConsumer {
		args["x-single-active-consumer"] = true
	}

	if _, err := ch.QueueDeclare(consumer.Name, true, false, false, false, args); err != nil {
		return fmt.Errorf("declare queue %s (queue arguments cannot be changed in place, see make reset-topology): %w",
			consumer.Name, err)
	}
	if err := ch.QueueBind(consumer.Name, consumer.Pattern, ordersExchange, false, nil); err != nil {
		return fmt.Errorf("bind queue %s to %s: %w", consumer.Name, consumer.Pattern, err)
	}
	if err := ch.QueueBind(consumer.Name, consumer.Name, consumer.RedeliverExchange(), false, nil); err != nil {
		return fmt.Errorf("bind queue %s to %s: %w", consumer.Name, consumer.RedeliverExchange(), err)
	}

	// One queue per delay: a single queue with mixed TTLs would let the message at
	// the head hold back everything behind it until its own delay expires.
	for attempt := range consumer.Backoff {
		name := consumer.RetryQueue(attempt)
		retryArgs := quorumArgs()
		retryArgs["x-message-ttl"] = int32(consumer.Backoff[attempt].Milliseconds())
		retryArgs["x-dead-letter-exchange"] = consumer.RedeliverExchange()
		retryArgs["x-dead-letter-routing-key"] = consumer.Name
		if _, err := ch.QueueDeclare(name, true, false, false, false, retryArgs); err != nil {
			return fmt.Errorf("declare queue %s: %w", name, err)
		}
	}

	return nil
}
