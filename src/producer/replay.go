// SPDX-License-Identifier: Apache-2.0
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Replay reads the stream from wherever it is told to start.
//
// This is the whole point of a stream in one command. The queues in this project can
// only be read forwards, once, and only by whoever is next in line; the same events in
// a stream can be read again, from any point, by anyone, without disturbing whoever
// else is reading. Nothing here consumes anything in the queue sense: the records stay
// exactly where they were.
//
//	replay -from first          every record still retained
//	replay -from last           the most recent record, then whatever follows
//	replay -from next           nothing yet, then what arrives from now on
//	replay -from 42             from that offset
//	replay -from 10m            from ten minutes ago
//	replay -from 2026-01-01T00:00:00Z
func Replay(args []string, logger *slog.Logger) error {
	flags := flag.NewFlagSet("replay", flag.ContinueOnError)
	from := flags.String("from", "first", "where to start: first, last, next, an offset, an interval like 10m, or an RFC3339 time")
	count := flags.Int("count", 20, "stop after this many records, 0 to follow the stream")
	timeout := flags.Duration("timeout", 15*time.Second, "give up if nothing arrives for this long")
	noPrefetch := flags.Bool("no-prefetch", false, "skip basic.qos, which a stream refuses to be consumed without")
	if err := flags.Parse(args); err != nil {
		return err
	}

	offset, err := parseOffset(*from)
	if err != nil {
		return err
	}

	broker := &Broker{URLs: envList("RABBITMQ_URL"), Logger: logger}
	if err := broker.Connect(); err != nil {
		return err
	}
	defer broker.Close()

	ch, err := broker.Channel()
	if err != nil {
		return err
	}

	// Not optional. A stream consumer without a QoS is refused with
	// PRECONDITION_FAILED, because a stream never removes anything and so cannot infer
	// how much a reader wants; the window has to be stated. -no-prefetch exists to show
	// the refusal rather than to be useful.
	if !*noPrefetch {
		if err := ch.Qos(envInt("STREAM_PREFETCH", 100), 0, false); err != nil {
			return fmt.Errorf("set prefetch (a stream consumer must have one): %w", err)
		}
	}

	deliveries, err := ch.Consume(StreamQueue, "", false, false, false, false, amqp.Table{
		"x-stream-offset": offset,
	})
	if err != nil {
		return fmt.Errorf("consume %s from %v: %w", StreamQueue, offset, err)
	}

	fmt.Printf("reading %s from %s\n", StreamQueue, *from)
	idle := time.NewTimer(*timeout)
	defer idle.Stop()

	read := 0
	for {
		select {
		case delivery, ok := <-deliveries:
			if !ok {
				fmt.Printf("the stream closed after %d record(s)\n", read)
				return nil
			}
			read++
			printRecord(delivery)
			// Acknowledging a stream record moves the credit window along. It does not
			// remove anything and it does not remember anything either: an AMQP 0.9.1
			// consumer that wants to resume where it stopped has to store the offset
			// itself, which is what the dedicated stream protocol adds.
			if err := delivery.Ack(false); err != nil {
				return fmt.Errorf("ack: %w", err)
			}
			if *count > 0 && read >= *count {
				fmt.Printf("stopped after %d record(s); the stream still holds all of them\n", read)
				return nil
			}
			idle.Reset(*timeout)
		case <-idle.C:
			fmt.Printf("nothing further after %d record(s)\n", read)
			return nil
		}
	}
}

func printRecord(delivery amqp.Delivery) {
	offset, _ := delivery.Headers["x-stream-offset"].(int64)

	var order Order
	summary := "unparseable"
	if err := json.Unmarshal(delivery.Body, &order); err == nil {
		summary = fmt.Sprintf("%s for %s, %d %s", order.OrderID, order.CustomerID, order.AmountUnits, order.Currency)
	}
	fmt.Printf("  offset %-6d %-24s %s\n", offset, delivery.RoutingKey, summary)
}

// parseOffset turns the command line into what the broker expects, which is a
// different type for each kind of answer rather than a string.
func parseOffset(from string) (any, error) {
	switch from {
	case "first", "last", "next":
		return from, nil
	}
	// int64 rather than uint64: the AMQP table encoding this client implements has no
	// unsigned 64 bit type, so a uint64 is refused before it reaches the broker.
	if offset, err := strconv.ParseInt(from, 10, 64); err == nil {
		return offset, nil
	}
	if at, err := time.Parse(time.RFC3339, from); err == nil {
		return at, nil
	}
	// An interval is passed through as a string: the broker understands 10m, 2h, 1d.
	if _, err := time.ParseDuration(from); err == nil {
		return from, nil
	}
	return nil, fmt.Errorf("cannot read %q as first, last, next, an offset, an interval or an RFC3339 time", from)
}

// StreamInfo prints what the broker holds, which is the number a queue cannot have:
// records that have been read and are still there.
func StreamInfo(logger *slog.Logger) error {
	broker := &Broker{URLs: envList("RABBITMQ_URL"), Logger: logger}
	if err := broker.Connect(); err != nil {
		return err
	}
	defer broker.Close()

	ch, err := broker.Channel()
	if err != nil {
		return err
	}
	// A passive declare asks about a stream without changing it, and unlike an active
	// one it does not need the arguments to match.
	stream, err := ch.QueueInspect(StreamQueue)
	if err != nil {
		return fmt.Errorf("inspect %s: %w", StreamQueue, err)
	}

	fmt.Printf("%s holds %d record(s) and has %d consumer(s)\n", stream.Name, stream.Messages, stream.Consumers)
	fmt.Println("Consuming does not reduce that count; only x-max-age and x-max-length-bytes do.")
	return nil
}

func exitOn(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
