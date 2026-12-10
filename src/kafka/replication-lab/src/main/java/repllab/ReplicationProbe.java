/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package repllab;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.stereotype.Component;

/**
 * Tries to write and read every (RF, minISR) combination while a chosen number
 * of brokers is down, and reports what happened.
 *
 * Writes use acks=all, because acks=1 would make the whole exercise
 * meaningless: it reports success as soon as the leader has the record,
 * regardless of how many replicas exist or how many are in sync. The question
 * this lab exists to answer -- what does a topic survive -- is only asked by a
 * producer that waits for the in-sync set.
 */
@Component
public class ReplicationProbe {

    private final LabProperties properties;

    public ReplicationProbe(LabProperties properties) {
        this.properties = properties;
    }

    /** Creates every combination's topic. Only the first phase needs this. */
    void createTopics() throws Exception {
        try (Admin admin = admin()) {
            List<NewTopic> topics = new ArrayList<>();
            for (Combo combo : Combo.ALL) {
                NewTopic topic = new NewTopic(combo.topic(properties.topicPrefix()),
                        properties.partitions(), (short) combo.replicationFactor());
                topic.configs(Map.of(
                        TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, Integer.toString(combo.minInSync()),
                        // An unclean election would let a replica that is behind
                        // become leader, which changes the answer to "is anything
                        // lost" from the topic's own settings to luck.
                        TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "false"));
                topics.add(topic);
            }
            for (NewTopic topic : topics) {
                try {
                    admin.createTopics(List.of(topic)).all().get();
                } catch (ExecutionException e) {
                    if (!(e.getCause() instanceof org.apache.kafka.common.errors.TopicExistsException)) {
                        throw e;
                    }
                }
            }
        }
    }

    List<PhaseResult> probe() {
        List<PhaseResult> results = new ArrayList<>();
        for (Combo combo : Combo.ALL) {
            results.add(probe(combo));
        }
        return results;
    }

    private PhaseResult probe(Combo combo) {
        String topic = combo.topic(properties.topicPrefix());
        int attempted = properties.recordsPerPhase();
        int acked = 0;
        String writeError = null;

        try (KafkaProducer<String, String> producer = producer()) {
            // Issued together, waited on afterwards. Waiting on each send in
            // turn makes a phase cost one delivery timeout per record aimed at
            // a partition whose only replica is down -- minutes, for a fact
            // that takes fifteen seconds to establish.
            List<java.util.concurrent.Future<org.apache.kafka.clients.producer.RecordMetadata>> sent =
                    new ArrayList<>();
            for (int i = 0; i < attempted; i++) {
                // Each record is tagged with the phase that wrote it, so a later
                // read can say which ones survived rather than only how many.
                String value = "p" + properties.brokersDown() + "-" + i;
                sent.add(producer.send(new ProducerRecord<>(topic, value, value)));
            }
            for (var future : sent) {
                try {
                    future.get(properties.writeTimeoutMs() * 2L, TimeUnit.MILLISECONDS);
                    acked++;
                } catch (Exception e) {
                    if (writeError == null) {
                        writeError = rootName(e);
                    }
                }
            }
        } catch (Exception e) {
            writeError = writeError == null ? rootName(e) : writeError;
        }

        int readable = 0;
        String readError = null;
        try (KafkaConsumer<String, String> consumer = consumer()) {
            var partitions = consumer.partitionsFor(topic, Duration.ofSeconds(10));
            List<org.apache.kafka.common.TopicPartition> assignment = new ArrayList<>();
            for (var info : partitions) {
                assignment.add(new org.apache.kafka.common.TopicPartition(topic, info.partition()));
            }
            consumer.assign(assignment);
            consumer.seekToBeginning(assignment);
            long deadline = System.nanoTime() + Duration.ofMillis(properties.readTimeoutMs()).toNanos();
            Map<String, Integer> seen = new HashMap<>();
            while (System.nanoTime() < deadline) {
                ConsumerRecords<String, String> batch = consumer.poll(Duration.ofMillis(500));
                if (batch.isEmpty() && readable > 0) {
                    break;
                }
                for (ConsumerRecord<String, String> record : batch) {
                    seen.merge(record.value(), 1, Integer::sum);
                    readable++;
                }
            }
        } catch (Exception e) {
            readError = rootName(e);
        }

        return new PhaseResult(properties.brokersDown(), combo.replicationFactor(), combo.minInSync(),
                attempted, acked, writeError, readable, readError);
    }

    private Admin admin() {
        Properties config = new Properties();
        config.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, properties.bootstrap());
        config.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, 15_000);
        config.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 20_000);
        return Admin.create(config);
    }

    private KafkaProducer<String, String> producer() {
        Properties config = new Properties();
        config.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.bootstrap());
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        config.put(ProducerConfig.ACKS_CONFIG, "all");
        config.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        // A refusal has to come back as an error rather than as retries that
        // outlive the experiment: NOT_ENOUGH_REPLICAS is retriable, and the
        // default delivery timeout would keep trying for two minutes.
        config.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, properties.writeTimeoutMs());
        config.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, properties.writeTimeoutMs() / 2);
        config.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, properties.writeTimeoutMs());
        return new KafkaProducer<>(config);
    }

    private KafkaConsumer<String, String> consumer() {
        Properties config = new Properties();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, properties.bootstrap());
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.REQUEST_TIMEOUT_MS_CONFIG, 15_000);
        config.put(ConsumerConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, 20_000);
        return new KafkaConsumer<>(config);
    }

    static String rootName(Throwable t) {
        Throwable cause = t;
        while (cause.getCause() != null) {
            cause = cause.getCause();
        }
        return cause.getClass().getSimpleName();
    }
}
