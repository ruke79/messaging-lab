// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0
package kafka

import (
	"testing"
	"time"

	"github.com/IBM/sarama"
)

func configFor(t *testing.T, env map[string]string) (*sarama.Config, error) {
	t.Helper()
	for name, value := range env {
		t.Setenv(name, value)
	}

	c := sarama.NewConfig()
	c.Version = ProtocolVersion
	c.Producer.Return.Successes = true
	c.Producer.Retry.Max = 10

	if err := applyDurability(c); err != nil {
		return nil, err
	}
	return c, nil
}

func TestDurabilityDefaultsAreTheDurableOnes(t *testing.T) {
	c, err := configFor(t, nil)
	if err != nil {
		t.Fatalf("applyDurability: %v", err)
	}

	if c.Producer.RequiredAcks != sarama.WaitForAll {
		t.Errorf("RequiredAcks = %v, want WaitForAll", c.Producer.RequiredAcks)
	}
	if !c.Producer.Idempotent {
		t.Error("Idempotent = false, want true")
	}
	if c.Net.MaxOpenRequests != 1 {
		t.Errorf("MaxOpenRequests = %d, want 1", c.Net.MaxOpenRequests)
	}
	if err := c.Validate(); err != nil {
		t.Errorf("default config rejected by sarama: %v", err)
	}
}

// The rule chapter 3 states as a dependency between settings is enforced by the
// client, not merely recommended: asking for idempotence while lowering acks is
// refused outright rather than silently downgraded.
func TestIdempotenceRefusesLoweredAcks(t *testing.T) {
	c, err := configFor(t, map[string]string{"KAFKA_PRODUCER_ACKS": "1"})
	if err != nil {
		t.Fatalf("applyDurability: %v", err)
	}

	err = c.Validate()
	if err == nil {
		t.Fatal("sarama accepted acks=1 with idempotence, want rejection")
	}
	t.Logf("sarama rejected it with: %v", err)
}

func TestLoweredAcksNeedsIdempotenceOff(t *testing.T) {
	c, err := configFor(t, map[string]string{
		"KAFKA_PRODUCER_ACKS":        "1",
		"KAFKA_PRODUCER_IDEMPOTENCE": "false",
	})
	if err != nil {
		t.Fatalf("applyDurability: %v", err)
	}

	if c.Producer.RequiredAcks != sarama.WaitForLocal {
		t.Errorf("RequiredAcks = %v, want WaitForLocal", c.Producer.RequiredAcks)
	}
	if c.Net.MaxOpenRequests != 5 {
		t.Errorf("MaxOpenRequests = %d, want 5", c.Net.MaxOpenRequests)
	}
	if err := c.Validate(); err != nil {
		t.Errorf("acks=1 without idempotence rejected: %v", err)
	}
}

func TestAcksZeroIsAccepted(t *testing.T) {
	c, err := configFor(t, map[string]string{
		"KAFKA_PRODUCER_ACKS":        "0",
		"KAFKA_PRODUCER_IDEMPOTENCE": "false",
	})
	if err != nil {
		t.Fatalf("applyDurability: %v", err)
	}

	if c.Producer.RequiredAcks != sarama.NoResponse {
		t.Errorf("RequiredAcks = %v, want NoResponse", c.Producer.RequiredAcks)
	}
	if err := c.Validate(); err != nil {
		t.Errorf("acks=0 rejected: %v", err)
	}
}

func TestBatchingKnobs(t *testing.T) {
	c, err := configFor(t, map[string]string{
		"KAFKA_PRODUCER_LINGER":      "50ms",
		"KAFKA_PRODUCER_BATCH_BYTES": "65536",
	})
	if err != nil {
		t.Fatalf("applyDurability: %v", err)
	}

	if c.Producer.Flush.Frequency != 50*time.Millisecond {
		t.Errorf("Flush.Frequency = %v, want 50ms", c.Producer.Flush.Frequency)
	}
	if c.Producer.Flush.Bytes != 65536 {
		t.Errorf("Flush.Bytes = %d, want 65536", c.Producer.Flush.Bytes)
	}
}

func TestUnknownAcksIsRejectedEarly(t *testing.T) {
	if _, err := configFor(t, map[string]string{"KAFKA_PRODUCER_ACKS": "quorum"}); err == nil {
		t.Fatal("applyDurability accepted an unknown acks value")
	}
}
