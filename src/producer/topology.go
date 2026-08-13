// SPDX-License-Identifier: Apache-2.0
package main

import (
	"fmt"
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
}

var Consumers = []Consumer{
	{Name: "accounting", Pattern: "order.#", Backoff: []time.Duration{
		5 * time.Second, 30 * time.Second, 5 * time.Minute,
	}},
	{Name: "notify", Pattern: "order.placed.#"},
}

// RedeliverExchange is the direct exchange a retry queue dead letters into. It is
// per consumer on purpose: dead lettering back into the shared orders exchange
// would redeliver the message to every other consumer as well.
func (c Consumer) RedeliverExchange() string { return c.Name + ".redeliver" }

func (c Consumer) RetryQueue(attempt int) string {
	return fmt.Sprintf("%s.retry.%s", c.Name, shortDuration(c.Backoff[attempt]))
}

func shortDuration(d time.Duration) string {
	switch {
	case d >= time.Minute:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	default:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	}
}

// DeclareTopology is idempotent, so every service can call it on startup and none
// of them has to assume another one got there first.
func DeclareTopology(ch *amqp.Channel, ordersExchange, deadExchange string) error {
	for _, exchange := range []string{ordersExchange, deadExchange} {
		if err := ch.ExchangeDeclare(exchange, amqp.ExchangeTopic, true, false, false, false, nil); err != nil {
			return fmt.Errorf("declare exchange %s: %w", exchange, err)
		}
	}

	// Everything that is given up on lands in one queue, tagged by which consumer
	// gave up, so there is a single place to look and to replay from.
	if _, err := ch.QueueDeclare(deadExchange, true, false, false, false, quorum(nil)); err != nil {
		return fmt.Errorf("declare queue %s: %w", deadExchange, err)
	}
	if err := ch.QueueBind(deadExchange, "#", deadExchange, false, nil); err != nil {
		return fmt.Errorf("bind queue %s: %w", deadExchange, err)
	}

	for _, consumer := range Consumers {
		if err := declareConsumer(ch, consumer, ordersExchange, deadExchange); err != nil {
			return err
		}
	}

	return nil
}

func declareConsumer(ch *amqp.Channel, consumer Consumer, ordersExchange, deadExchange string) error {
	if err := ch.ExchangeDeclare(consumer.RedeliverExchange(), amqp.ExchangeDirect, true, false, false, false, nil); err != nil {
		return fmt.Errorf("declare exchange %s: %w", consumer.RedeliverExchange(), err)
	}

	// A rejected message goes to the dead letter exchange rather than back onto the
	// queue, so a message nothing can handle cannot spin in front of the rest.
	args := quorum(amqp.Table{
		"x-dead-letter-exchange":    deadExchange,
		"x-dead-letter-routing-key": "dead." + consumer.Name,
	})
	if _, err := ch.QueueDeclare(consumer.Name, true, false, false, false, args); err != nil {
		return fmt.Errorf("declare queue %s: %w", consumer.Name, err)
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
		retryArgs := quorum(amqp.Table{
			"x-message-ttl":             int32(consumer.Backoff[attempt].Milliseconds()),
			"x-dead-letter-exchange":    consumer.RedeliverExchange(),
			"x-dead-letter-routing-key": consumer.Name,
		})
		if _, err := ch.QueueDeclare(name, true, false, false, false, retryArgs); err != nil {
			return fmt.Errorf("declare queue %s: %w", name, err)
		}
	}

	return nil
}

// Classic mirrored queues were removed in RabbitMQ 4, so a queue that has to
// survive losing a node is a quorum queue.
func quorum(args amqp.Table) amqp.Table {
	if args == nil {
		args = amqp.Table{}
	}
	args["x-queue-type"] = "quorum"
	return args
}
