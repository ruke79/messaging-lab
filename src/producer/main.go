// SPDX-License-Identifier: Apache-2.0
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/google/uuid"
	_ "github.com/lib/pq"
	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

var logger = slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))

func main() {
	// Two modes in one binary, so reading the stream needs no second service and no
	// second image: the subcommands are for looking, the default is the pipeline.
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "replay":
			exitOn(Replay(os.Args[2:], logger))
			return
		case "stream-info":
			exitOn(StreamInfo(logger))
			return
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	shutdownTracing := StartTracing(ctx, logger)
	defer func() {
		// Spans are batched, so without this the last few never leave the process.
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := shutdownTracing(shutdown); err != nil {
			logger.Warn("tracing did not shut down cleanly", slog.Any("error", err))
		}
	}()

	db, err := openDB(ctx, mustEnv("DB_URL"))
	if err != nil {
		logger.Error("cannot reach the database", slog.Any("error", err))
		os.Exit(1)
	}
	defer db.Close()

	ordersExchange := envOr("ORDERS_EXCHANGE", "orders")
	deadExchange := envOr("DEAD_EXCHANGE", "orders.dead")

	// The topology is declared on every new channel, not just the first: it is
	// idempotent, and re-declaring means a broker that came back without its
	// definitions is put right before anything is published to it.
	broker := &Broker{
		URLs:   envList("RABBITMQ_URL"),
		Logger: logger,
		OnCreate: func(ch *amqp.Channel) error {
			if err := DeclareTopology(ch, ordersExchange, deadExchange); err != nil {
				return err
			}
			if err := ch.Confirm(false); err != nil {
				return fmt.Errorf("put channel in confirm mode: %w", err)
			}
			// A routing key that matches no binding is otherwise dropped in silence.
			returns := make(chan amqp.Return, 1)
			ch.NotifyReturn(returns)
			go func() {
				for returned := range returns {
					logger.Error("message was routed nowhere and came back",
						slog.String("messageId", returned.MessageId),
						slog.String("routingKey", returned.RoutingKey))
				}
			}()
			return nil
		},
	}
	if err := broker.Connect(); err != nil {
		logger.Error("cannot reach RabbitMQ", slog.Any("error", err))
		os.Exit(1)
	}
	defer broker.Close()
	logger.Info("connected and topology declared")

	dispatcher := &Dispatcher{
		DB:             db,
		Broker:         broker,
		Exchange:       ordersExchange,
		BatchSize:      envInt("OUTBOX_BATCH_SIZE", 50),
		PollInterval:   envDuration("OUTBOX_POLL_INTERVAL", 500*time.Millisecond),
		ConfirmTimeout: envDuration("OUTBOX_CONFIRM_TIMEOUT", 10*time.Second),
		Logger:         logger,
	}
	dispatcher.Start(ctx)

	mux := http.NewServeMux()
	mux.HandleFunc("POST /orders", placeOrder(db))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	// The root span of everything that follows, including a publish that happens after
	// this request has returned.
	server := &http.Server{
		Addr:    ":" + envOr("PRODUCER_PORT", "8080"),
		Handler: otelhttp.NewHandler(mux, "producer"),
	}
	go func() {
		logger.Info("listening", slog.String("addr", server.Addr))
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("http server failed", slog.Any("error", err))
		}
	}()

	<-ctx.Done()
	logger.Info("shutting down")
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = server.Shutdown(shutdown)
}

type placeOrderRequest struct {
	CustomerID  string `json:"customerId"`
	AmountUnits int64  `json:"amountUnits"`
	Currency    string `json:"currency"`
	// Poison asks for a body that no consumer can parse, to exercise the path that
	// gives up on a message instead of retrying it.
	Poison bool `json:"poison"`
	// FailTimes asks the accounting consumer to fail this order that many times
	// before accepting it, to exercise the retry ladder.
	FailTimes int `json:"failTimes"`
}

func placeOrder(db *sql.DB) http.HandlerFunc {
	threshold := int64(envInt("HIGH_VALUE_THRESHOLD", 500))

	return func(w http.ResponseWriter, r *http.Request) {
		var request placeOrderRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			http.Error(w, "invalid body", http.StatusBadRequest)
			return
		}
		if request.Currency == "" {
			request.Currency = "USD"
		}

		order := Order{
			OrderID:     uuid.NewString(),
			CustomerID:  request.CustomerID,
			AmountUnits: request.AmountUnits,
			Currency:    request.Currency,
			State:       "PLACED",
		}

		// The routing key is the whole of the routing decision. accounting binds
		// order.# so it sees every order; notify binds order.placed.# so it never
		// sees a cancellation. Neither of them filters anything itself.
		routingKey := "order.placed"
		// Priority is ignored unless the destination queue was declared with
		// x-max-priority, which is why it can be set unconditionally here.
		var priority uint8
		if order.AmountUnits >= threshold {
			routingKey = "order.placed.high_value"
			priority = 5
		}

		messageID := uuid.NewString()
		if err := RecordOrder(r.Context(), db, order, messageID, routingKey, priority); err != nil {
			logger.Error("cannot record the order", slog.Any("error", err))
			http.Error(w, "could not record the order", http.StatusInternalServerError)
			return
		}

		if request.Poison || request.FailTimes > 0 {
			if err := tagForTesting(r.Context(), db, messageID, request); err != nil {
				logger.Error("cannot tag the order", slog.Any("error", err))
			}
		}

		logger.Info("order recorded",
			slog.String("orderId", order.OrderID),
			slog.String("routingKey", routingKey))

		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{
			"orderId":   order.OrderID,
			"messageId": messageID,
		})
	}
}

// tagForTesting rewrites the queued payload so the consumers can be made to fail
// on demand. It exists for the failure scenarios in test/, nothing else.
func tagForTesting(ctx context.Context, db *sql.DB, messageID string, request placeOrderRequest) error {
	if request.Poison {
		_, err := db.ExecContext(ctx,
			`UPDATE outbox SET payload = '"not-an-order"'::jsonb WHERE message_id = $1`, messageID)
		return err
	}

	_, err := db.ExecContext(ctx,
		`UPDATE outbox SET payload = jsonb_set(payload, '{failTimes}', $2::jsonb) WHERE message_id = $1`,
		messageID, strconv.Itoa(request.FailTimes))
	return err
}

func openDB(ctx context.Context, url string) (*sql.DB, error) {
	db, err := sql.Open("postgres", url)
	if err != nil {
		return nil, err
	}

	// Compose only waits for the container, not for Postgres to accept queries.
	var lastErr error
	for attempt := 1; attempt <= 30; attempt++ {
		if lastErr = db.PingContext(ctx); lastErr == nil {
			return db, nil
		}
		time.Sleep(time.Second)
	}

	return nil, lastErr
}

func mustEnv(name string) string {
	value := os.Getenv(name)
	if value == "" {
		logger.Error("required environment variable is not set", slog.String("name", name))
		os.Exit(1)
	}
	return value
}

// envList reads one or more comma separated URLs. One node and a whole cluster
// are then the same variable, which is what keeps the cluster overlay to nothing
// but a different value for it.
func envList(name string) []string {
	var urls []string
	for _, part := range strings.Split(mustEnv(name), ",") {
		if trimmed := strings.TrimSpace(part); trimmed != "" {
			urls = append(urls, trimmed)
		}
	}
	if len(urls) == 0 {
		logger.Error("no usable url", slog.String("name", name))
		os.Exit(1)
	}
	return urls
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func envInt(name string, fallback int) int {
	value, err := strconv.Atoi(os.Getenv(name))
	if err != nil || value <= 0 {
		return fallback
	}
	return value
}

func envDuration(name string, fallback time.Duration) time.Duration {
	value, err := time.ParseDuration(os.Getenv(name))
	if err != nil || value <= 0 {
		return fallback
	}
	return value
}
