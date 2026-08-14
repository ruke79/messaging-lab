// SPDX-License-Identifier: Apache-2.0
package main

import (
	"context"
	"log/slog"
	"os"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"go.opentelemetry.io/otel/trace"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Tracer is used by the request handler and the dispatcher. It is a no-op unless
// tracing was configured, so nothing below needs to check first.
var Tracer = otel.Tracer("producer")

// StartTracing wires up an exporter when OTEL_TRACES_EXPORTER asks for one, and
// returns a shutdown function. With nothing configured it returns a no-op, which is
// what keeps compose.tracing.yaml optional.
func StartTracing(ctx context.Context, logger *slog.Logger) func(context.Context) error {
	if os.Getenv("OTEL_TRACES_EXPORTER") != "otlp" {
		return func(context.Context) error { return nil }
	}

	exporter, err := otlptracehttp.New(ctx)
	if err != nil {
		logger.Error("cannot start the trace exporter", slog.Any("error", err))
		return func(context.Context) error { return nil }
	}

	provider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(resource.NewWithAttributes(
			semconv.SchemaURL,
			semconv.ServiceName(envOr("OTEL_SERVICE_NAME", "producer")),
		)),
	)
	otel.SetTracerProvider(provider)
	// W3C, because that is what the Java agent and the .NET SDK on the other side of
	// the broker read. A propagator that is not set defaults to none, and then the
	// context is injected nowhere and every consumer starts its own trace.
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{},
	))
	Tracer = provider.Tracer("producer")
	logger.Info("tracing enabled")

	return provider.Shutdown
}

// amqpHeaderCarrier lets the propagator write into and read from AMQP headers, which
// is the only part of a message a broker carries for free.
type amqpHeaderCarrier amqp.Table

func (c amqpHeaderCarrier) Get(key string) string {
	if value, ok := c[key].(string); ok {
		return value
	}
	return ""
}

func (c amqpHeaderCarrier) Set(key, value string) { c[key] = value }

func (c amqpHeaderCarrier) Keys() []string {
	keys := make([]string, 0, len(c))
	for key := range c {
		keys = append(keys, key)
	}
	return keys
}

// InjectTrace writes the current trace context into a message's headers.
func InjectTrace(ctx context.Context, headers amqp.Table) amqp.Table {
	if headers == nil {
		headers = amqp.Table{}
	}
	otel.GetTextMapPropagator().Inject(ctx, amqpHeaderCarrier(headers))
	return headers
}

// ContextFromTraceparent rebuilds a context from a stored traceparent.
//
// This is the part an outbox forces and a direct publisher never meets. The request
// that accepted the order is finished long before the dispatcher publishes it, so the
// trace context cannot be held in memory -- it is written into the outbox row with the
// event and read back here, which is what keeps the publish in the same trace as the
// POST that caused it.
func ContextFromTraceparent(ctx context.Context, traceparent, tracestate string) context.Context {
	if traceparent == "" {
		return ctx
	}
	carrier := propagation.MapCarrier{"traceparent": traceparent}
	if tracestate != "" {
		carrier["tracestate"] = tracestate
	}
	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}

// TraceparentOf renders the current context for storage.
func TraceparentOf(ctx context.Context) (string, string) {
	carrier := propagation.MapCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)
	return carrier.Get("traceparent"), carrier.Get("tracestate")
}

// PublishAttributes describe a publish the way the semantic conventions do, so the
// span reads the same as one from an instrumented client.
func PublishAttributes(exchange, routingKey, messageID string) []attribute.KeyValue {
	return []attribute.KeyValue{
		semconv.MessagingSystemRabbitmq,
		semconv.MessagingOperationTypePublish,
		semconv.MessagingDestinationName(exchange),
		semconv.MessagingRabbitmqDestinationRoutingKey(routingKey),
		semconv.MessagingMessageID(messageID),
	}
}

// SpanKindProducer is re-exported so the dispatcher does not import trace directly.
const SpanKindProducer = trace.SpanKindProducer
