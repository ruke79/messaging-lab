// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0
package kafka

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"time"

	"github.com/IBM/sarama"
)

type TopicSpec struct {
	Partitions        int32
	ReplicationFactor int16
	MinInsyncReplicas int
}

func TopicSpecFromEnv() TopicSpec {
	return TopicSpec{
		Partitions:        int32(envInt("KAFKA_TOPIC_PARTITIONS", 3)),
		ReplicationFactor: int16(envInt("KAFKA_TOPIC_REPLICATION_FACTOR", 1)),
		MinInsyncReplicas: envInt("KAFKA_TOPIC_MIN_INSYNC_REPLICAS", 1),
	}
}

func envInt(name string, fallback int) int {
	raw := os.Getenv(name)
	if raw == "" {
		return fallback
	}

	value, err := strconv.Atoi(raw)
	if err != nil || value < 1 {
		return fallback
	}

	return value
}

// EnsureTopic creates the orders topic when it is missing, so the demo does not
// depend on the broker's topic auto-creation and gets the partition count,
// replication factor and min.insync.replicas it was configured for.
//
// Because auto-creation is off, this is the only thing that provisions the
// topic, so a broker that is listening but not yet serving metadata is retried
// rather than leaving the pipeline without a topic.
func EnsureTopics(brokers []string, spec TopicSpec, logger *slog.Logger, topics ...string) error {
	return retry("Topic provisioning", logger, func() error {
		return ensureTopics(brokers, spec, logger, topics)
	})
}

func retry(what string, logger *slog.Logger, attempt func() error) error {
	const attempts = 5

	var err error
	for i := 1; i <= attempts; i++ {
		if err = attempt(); err == nil {
			return nil
		}

		if i < attempts {
			backoff := time.Duration(i) * time.Second
			logger.Warn(fmt.Sprintf("%s attempt %d/%d failed, retrying in %v: %v", what, i, attempts, backoff, err))
			time.Sleep(backoff)
		}
	}

	return err
}

func ensureTopics(brokers []string, spec TopicSpec, logger *slog.Logger, topics []string) error {
	saramaConfig := sarama.NewConfig()
	saramaConfig.Version = ProtocolVersion
	saramaConfig.ClientID = "checkout-admin"
	saramaConfig.Admin.Timeout = 30 * time.Second

	// The admin client authenticates too, and it needs more than the producer does:
	// creating a topic is a Create on the topic and a DescribeConfigs to read back
	// what the broker settled on.
	if err := applySASL(saramaConfig); err != nil {
		return err
	}

	admin, err := sarama.NewClusterAdmin(brokers, saramaConfig)
	if err != nil {
		return fmt.Errorf("failed to connect the Kafka admin client: %w", err)
	}
	defer func() {
		if closeErr := admin.Close(); closeErr != nil {
			logger.Warn(fmt.Sprintf("Failed to close the Kafka admin client: %v", closeErr))
		}
	}()

	metadata, err := admin.DescribeTopics(topics)
	if err != nil {
		return fmt.Errorf("failed to describe topics %v: %w", topics, err)
	}

	missing := make(map[string]bool, len(topics))
	for _, name := range topics {
		missing[name] = true
	}

	for _, topic := range metadata {
		switch topic.Err {
		case sarama.ErrNoError:
			if int32(len(topic.Partitions)) < spec.Partitions {
				logger.Warn(fmt.Sprintf(
					"Topic %s has %d partitions, fewer than the configured %d. Adding partitions changes how keys map to partitions, so it is left to an operator.",
					topic.Name, len(topic.Partitions), spec.Partitions))
			}
			logger.Info(fmt.Sprintf("Topic %s already exists with %d partitions", topic.Name, len(topic.Partitions)))
			missing[topic.Name] = false
		case sarama.ErrUnknownTopicOrPartition:
		default:
			return fmt.Errorf("failed to describe topic %q: %w", topic.Name, topic.Err)
		}
	}

	minInsyncReplicas := strconv.Itoa(spec.MinInsyncReplicas)
	for _, name := range topics {
		if !missing[name] {
			continue
		}

		detail := &sarama.TopicDetail{
			NumPartitions:     spec.Partitions,
			ReplicationFactor: spec.ReplicationFactor,
			ConfigEntries: map[string]*string{
				"min.insync.replicas": &minInsyncReplicas,
			},
		}

		if err := admin.CreateTopic(name, detail, false); err != nil {
			if errors.Is(err, sarama.ErrTopicAlreadyExists) {
				logger.Info(fmt.Sprintf("Topic %s was created concurrently by another client", name))
				continue
			}
			return fmt.Errorf("failed to create topic %q: %w", name, err)
		}

		logger.Info(fmt.Sprintf(
			"Created topic %s with %d partitions, replication factor %d and min.insync.replicas %d",
			name, spec.Partitions, spec.ReplicationFactor, spec.MinInsyncReplicas))
	}

	return nil
}
