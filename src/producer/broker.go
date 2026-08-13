// SPDX-License-Identifier: Apache-2.0
package main

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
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
	// URLs is every node this publisher may use. Replicating a queue across a
	// cluster buys nothing if the client only knows the node that stopped, and this
	// client has no equivalent of the address list the Java and .NET clients take:
	// trying the entries in turn is the whole of the feature.
	URLs     []string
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

	conn, err := b.dialAny()
	if err != nil {
		return nil, err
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

	b.watchBlocked(conn)

	b.conn, b.ch = conn, ch
	return ch, nil
}

// watchBlocked reports the one failure that is otherwise invisible.
//
// When the broker raises a memory or disk alarm it stops reading from publishing
// connections rather than refusing anything, so a publish is neither confirmed nor
// returned and the only symptom is a confirm that never arrives -- identical to
// what a queue with no quorum looks like. connection.blocked carries the reason,
// which is the difference between "the broker is out of memory" and a mystery.
func (b *Broker) watchBlocked(conn *amqp.Connection) {
	blockings := conn.NotifyBlocked(make(chan amqp.Blocking, 1))
	go func() {
		for blocking := range blockings {
			if blocking.Active {
				b.Logger.Warn("the broker blocked this connection, publishes will not be confirmed until it clears",
					slog.String("reason", blocking.Reason))
				continue
			}
			b.Logger.Info("the broker unblocked this connection")
		}
	}()
}

func (b *Broker) dialAny() (*amqp.Connection, error) {
	var errs []error
	for _, url := range b.URLs {
		conn, err := amqp.Dial(url)
		if err == nil {
			return conn, nil
		}
		errs = append(errs, fmt.Errorf("dial %s: %w", hostOf(url), err))
	}

	return nil, errors.Join(errs...)
}

// hostOf keeps credentials out of the logs; a failed dial otherwise prints the
// password in every message.
func hostOf(url string) string {
	if at := strings.LastIndex(url, "@"); at >= 0 {
		return url[at+1:]
	}
	return url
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
