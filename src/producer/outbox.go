// SPDX-License-Identifier: Apache-2.0
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"
)

type Order struct {
	OrderID     string `json:"orderId"`
	CustomerID  string `json:"customerId"`
	AmountUnits int64  `json:"amountUnits"`
	Currency    string `json:"currency"`
	State       string `json:"state"`
}

type OutboxRow struct {
	MessageID  string
	RoutingKey string
	Payload    []byte
	Priority   uint8
	// Carried so the publish can rejoin the trace of the request that recorded it.
	Traceparent string
	Tracestate  string
}

// RecordOrder writes the order and the event that announces it in one
// transaction. This is the whole reason the outbox exists: RabbitMQ has no log to
// rewind, so an event that was never published can never be recovered from the
// broker. Committing both together means the event is durable the moment the
// order is, and publishing becomes a separate, retryable step.
func RecordOrder(ctx context.Context, db *sql.DB, order Order, messageID, routingKey string, priority uint8) error {
	traceparent, tracestate := TraceparentOf(ctx)
	payload, err := json.Marshal(order)
	if err != nil {
		return fmt.Errorf("marshal order: %w", err)
	}

	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if _, err := tx.ExecContext(ctx,
		`INSERT INTO orders (order_id, customer_id, amount_units, currency, state)
		 VALUES ($1, $2, $3, $4, $5)`,
		order.OrderID, order.CustomerID, order.AmountUnits, order.Currency, order.State); err != nil {
		return fmt.Errorf("insert order: %w", err)
	}

	if _, err := tx.ExecContext(ctx,
		`INSERT INTO outbox (message_id, routing_key, payload, priority, traceparent, tracestate)
		 VALUES ($1, $2, $3, $4, NULLIF($5, ''), NULLIF($6, ''))`,
		messageID, routingKey, payload, priority, traceparent, tracestate); err != nil {
		return fmt.Errorf("insert outbox: %w", err)
	}

	return tx.Commit()
}

// ClaimUnpublished takes a batch of pending events. SKIP LOCKED lets more than one
// dispatcher run without two of them claiming the same row.
func ClaimUnpublished(ctx context.Context, tx *sql.Tx, limit int) ([]OutboxRow, error) {
	rows, err := tx.QueryContext(ctx,
		`SELECT message_id, routing_key, payload, priority,
		        COALESCE(traceparent, ''), COALESCE(tracestate, '') FROM outbox
		 WHERE published_at IS NULL
		 ORDER BY created_at
		 LIMIT $1
		 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return nil, fmt.Errorf("claim outbox: %w", err)
	}
	defer rows.Close()

	var claimed []OutboxRow
	for rows.Next() {
		var row OutboxRow
		if err := rows.Scan(&row.MessageID, &row.RoutingKey, &row.Payload, &row.Priority,
			&row.Traceparent, &row.Tracestate); err != nil {
			return nil, fmt.Errorf("scan outbox: %w", err)
		}
		claimed = append(claimed, row)
	}

	return claimed, rows.Err()
}

func MarkPublished(ctx context.Context, tx *sql.Tx, messageIDs []string, at time.Time) error {
	for _, id := range messageIDs {
		if _, err := tx.ExecContext(ctx,
			`UPDATE outbox SET published_at = $2 WHERE message_id = $1`, id, at); err != nil {
			return fmt.Errorf("mark %s published: %w", id, err)
		}
	}
	return nil
}
