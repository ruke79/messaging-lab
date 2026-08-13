// SPDX-License-Identifier: Apache-2.0
package main

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

type Dispatcher struct {
	DB             *sql.DB
	Broker         *Broker
	Exchange       string
	BatchSize      int
	PollInterval   time.Duration
	ConfirmTimeout time.Duration
	Logger         *slog.Logger
}

func (d *Dispatcher) Start(ctx context.Context) {
	go d.loop(ctx)
}

func (d *Dispatcher) loop(ctx context.Context) {
	ticker := time.NewTicker(d.PollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := d.dispatchBatch(ctx); err != nil {
				d.Logger.Error("outbox dispatch failed, will retry", slog.Any("error", err))
			}
		}
	}
}

// dispatchBatch holds the rows locked until their confirms arrive, so a crash
// anywhere in here rolls back and the events are simply dispatched again. That
// makes duplicates possible and loss impossible, which is why the consumers
// deduplicate on message id.
func (d *Dispatcher) dispatchBatch(ctx context.Context) error {
	channel, err := d.Broker.Channel()
	if err != nil {
		return err
	}

	tx, err := d.DB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	claimed, err := ClaimUnpublished(ctx, tx, d.BatchSize)
	if err != nil {
		return err
	}
	if len(claimed) == 0 {
		return nil
	}

	// One confirm channel for the whole batch: waiting on each publish in turn
	// would make throughput a function of the round trip time.
	confirms := make([]*amqp.DeferredConfirmation, 0, len(claimed))
	published := make([]string, 0, len(claimed))
	for _, row := range claimed {
		confirm, err := channel.PublishWithDeferredConfirmWithContext(ctx,
			d.Exchange, row.RoutingKey,
			true,  // mandatory: tell us when nothing is bound for this key
			false, // immediate is unsupported by modern brokers
			amqp.Publishing{
				MessageId:   row.MessageID,
				ContentType: "application/json",
				// Persistent alone does not make a message safe: it has to land in a
				// durable queue, and the publish has to be confirmed. All three here.
				DeliveryMode: amqp.Persistent,
				// Only honoured by a queue declared with x-max-priority, and only over
				// what is still in the queue. Anything already prefetched by a consumer
				// has left the ordering behind.
				Priority:  row.Priority,
				Timestamp: time.Now(),
				Body:      row.Payload,
			})
		if err != nil {
			return fmt.Errorf("publish %s: %w", row.MessageID, err)
		}
		confirms = append(confirms, confirm)
		published = append(published, row.MessageID)
	}

	deadline, cancel := context.WithTimeout(ctx, d.ConfirmTimeout)
	defer cancel()
	for i, confirm := range confirms {
		acked, err := confirm.WaitContext(deadline)
		if err != nil {
			return fmt.Errorf("waiting for confirm of %s: %w", published[i], err)
		}
		if !acked {
			// Two different faults arrive here as the same negative confirmation, and
			// naming only one of them sends the reader after the wrong thing. A queue at
			// x-max-length with reject-publish refuses the publish outright; a channel
			// that closes with publishes outstanding also resolves every one of them as
			// negative, because that is what this client does rather than leave them
			// pending. Either way the batch stays in the outbox and is published again,
			// so the backlog is the producer's problem rather than the broker's memory.
			return fmt.Errorf("publish of %s was not confirmed: the broker refused it (a bounded queue at x-max-length) or the channel closed with it in flight", published[i])
		}
	}

	if err := MarkPublished(ctx, tx, published, time.Now()); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}

	d.Logger.Info("published a batch of orders", slog.Int("count", len(published)))
	return nil
}
