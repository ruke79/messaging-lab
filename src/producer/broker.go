// SPDX-License-Identifier: Apache-2.0
package main

import (
	"fmt"
	"log/slog"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Broker hands out a channel that is open, reconnecting when the previous one
// died.
//
// This is not optional bookkeeping. The Java and .NET clients recover a dropped
// connection on their own, so the consumers in this project survive a broker
// restart without any code; the Go client does not, and a publisher that keeps
// using the channel it opened at startup simply fails forever after the first
// restart.
type Broker struct {
	URL      string
	Logger   *slog.Logger
	OnCreate func(*amqp.Channel) error

	mu   sync.Mutex
	conn *amqp.Connection
	ch   *amqp.Channel
}

// Channel returns a live channel, dialling again if the last one closed.
func (b *Broker) Channel() (*amqp.Channel, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.ch != nil && !b.ch.IsClosed() {
		return b.ch, nil
	}
	if b.ch != nil {
		b.Logger.Warn("the channel closed, reconnecting")
	}

	b.closeLocked()

	conn, err := amqp.Dial(b.URL)
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}

	ch, err := conn.Channel()
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("open channel: %w", err)
	}

	if b.OnCreate != nil {
		if err := b.OnCreate(ch); err != nil {
			_ = ch.Close()
			_ = conn.Close()
			return nil, err
		}
	}

	b.conn, b.ch = conn, ch
	return ch, nil
}

// Connect blocks until the broker answers, so startup does not depend on compose
// having brought RabbitMQ up first.
//
// Every failure is logged rather than only the last one. A queue that already
// exists with different arguments fails here with PRECONDITION_FAILED and will
// never succeed, and silence for the length of the retry budget makes that look
// like a slow broker instead of a misconfiguration.
func (b *Broker) Connect() error {
	const attempts = 30

	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		if _, lastErr = b.Channel(); lastErr == nil {
			return nil
		}
		b.Logger.Warn("cannot use the broker yet",
			slog.Int("attempt", attempt),
			slog.Int("of", attempts),
			slog.Any("error", lastErr))
		time.Sleep(time.Second)
	}

	return fmt.Errorf("after %d attempts: %w", attempts, lastErr)
}

func (b *Broker) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.closeLocked()
}

func (b *Broker) closeLocked() {
	if b.ch != nil {
		_ = b.ch.Close()
		b.ch = nil
	}
	if b.conn != nil {
		_ = b.conn.Close()
		b.conn = nil
	}
}
