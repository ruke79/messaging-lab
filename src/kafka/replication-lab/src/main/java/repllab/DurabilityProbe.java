/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package repllab;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.stereotype.Component;

/**
 * Why three copies on three machines beat one fsync on the leader.
 *
 * Chapter 7 keeps saying that Kafka acknowledges a write once enough replicas
 * have it, not once anyone has written it to disk: messages go to the page
 * cache, and reach the disk at segment rotation, at shutdown, or when Linux
 * decides. The argument for that being safe is explicit -- "three machines with
 * a copy of the data each, in different racks or availability zones, is safer
 * than writing messages to disk on the leader".
 *
 * That is three separate statements, and each one can be checked:
 *
 *   flush   the broker really is configured never to flush on a timer or a
 *           count -- read the settings back rather than trusting the default
 *   crash   killing the broker process loses nothing, because the page cache
 *           belongs to the kernel and the kernel did not die
 *   disk    destroying one machine's copy of the data loses nothing when two
 *           others hold it, and loses everything when nobody else does
 *
 * The last one is the premise itself, and its RF=1 control is the part that
 * makes it an argument rather than a reassurance.
 */
@Component
public class DurabilityProbe {

    private final LabProperties properties;

    public DurabilityProbe(LabProperties properties) {
        this.properties = properties;
    }

    String rf3Topic() {
        return properties.topicPrefix() + "durable-rf3";
    }

    String rf1Topic() {
        return properties.topicPrefix() + "durable-rf1";
    }

    // ------------------------------------------------------------------ flush

    /** What the broker will and will not do on its own, read back from it. */
    int reportFlushSettings() throws Exception {
        System.out.println("== does an acknowledgement mean the disk has it? ==");
        int failures = 0;
        try (Admin admin = admin()) {
            Node any = admin.describeCluster().nodes().get().iterator().next();
            ConfigResource resource = new ConfigResource(ConfigResource.Type.BROKER, Integer.toString(any.id()));
            Config config = admin.describeConfigs(List.of(resource)).all().get().get(resource);

            String byCount = value(config, "log.flush.interval.messages");
            String byTime = value(config, "log.flush.interval.ms");
            String segment = value(config, "log.segment.bytes");
            String rack = value(config, "broker.rack");

            System.out.printf("  broker %d  log.flush.interval.messages = %s%n", any.id(), byCount);
            System.out.printf("            log.flush.interval.ms       = %s%n", byTime);
            System.out.printf("            log.segment.bytes           = %s%n", segment);
            System.out.printf("            broker.rack                 = %s%n", rack);

            // Long.MAX_VALUE is not a large number of messages, it is "never".
            boolean neverByCount = String.valueOf(Long.MAX_VALUE).equals(byCount);
            boolean neverByTime = byTime == null || "null".equals(byTime) || byTime.isBlank();
            failures += check(neverByCount,
                    "nothing forces a flush by message count: the default is Long.MAX_VALUE, which is never");
            failures += check(neverByTime,
                    "and nothing forces one on a timer either: log.flush.interval.ms is unset");
            System.out.println("  note  so an acknowledged write is in the page cache of every in-sync");
            System.out.println("        replica, and on nobody's disk in particular. It reaches the disk");
            System.out.println("        at segment rotation (" + segment + " bytes), at a clean shutdown,");
            System.out.println("        or whenever Linux gets round to it.");
            if (rack != null && !rack.isBlank() && !"null".equals(rack)) {
                System.out.println("  note  broker.rack is set, so replicas are spread across racks -- the");
                System.out.println("        'different racks or availability zones' half of the argument.");
            } else {
                System.out.println("  note  broker.rack is not set here, so the copies may share a failure");
                System.out.println("        domain. Three copies in one rack is a weaker claim than the book's.");
            }
        }
        System.out.println();
        return failures;
    }

    // ------------------------------------------------------------------- seed

    /**
     * Writes the records whose survival is the whole question, and records how
     * many were acknowledged so a later phase can tell loss from lateness.
     */
    int seed() throws Exception {
        System.out.println("== writing records that are acknowledged but not necessarily on any disk ==");
        Map<String, Integer> acked = new LinkedHashMap<>();
        try (Admin admin = admin()) {
            create(admin, rf3Topic(), (short) 3, 2);
            create(admin, rf1Topic(), (short) 1, 1);
        }
        acked.put(rf3Topic(), produce(rf3Topic()));
        acked.put(rf1Topic(), produce(rf1Topic()));
        writeState(acked);

        try (Admin admin = admin()) {
            for (String topic : List.of(rf3Topic(), rf1Topic())) {
                TopicDescription description =
                        admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic);
                var partition = description.partitions().get(0);
                List<Integer> replicas = partition.replicas().stream().map(Node::id).sorted().toList();
                System.out.printf("  %-24s acked %d   leader %d   replicas %s%n",
                        topic, acked.get(topic),
                        partition.leader() == null ? -1 : partition.leader().id(), replicas);
                // The runner reads these to know what to kill and what to destroy.
                if (topic.equals(rf3Topic())) {
                    System.out.printf("LEADER rf3=%d%n",
                            partition.leader() == null ? -1 : partition.leader().id());
                }
                if (topic.equals(rf1Topic())) {
                    System.out.printf("HOLDER rf1=%d%n", replicas.get(0));
                }
            }
        }
        System.out.flush();
        System.out.println();
        return 0;
    }

    // ----------------------------------------------------------------- verify

    /** Reads both topics back and says what is still there. */
    int verify(String label, boolean expectRf1Loss) throws Exception {
        System.out.println("== " + label + " ==");
        Map<String, Integer> acked = readState();
        if (acked.isEmpty()) {
            System.out.println("  SKIP  nothing was seeded; run the seed step first");
            System.out.println();
            return 0;
        }
        int failures = 0;
        Map<String, Integer> readable = new LinkedHashMap<>();
        for (String topic : List.of(rf3Topic(), rf1Topic())) {
            readable.put(topic, consume(topic));
            System.out.printf("  %-24s acked %d   readable now %d%n",
                    topic, acked.getOrDefault(topic, 0), readable.get(topic));
        }

        int rf3Acked = acked.getOrDefault(rf3Topic(), 0);
        failures += check(readable.get(rf3Topic()) >= rf3Acked,
                "RF=3: every acknowledged record is still readable (" + readable.get(rf3Topic())
                        + "/" + rf3Acked + ")");

        int rf1Acked = acked.getOrDefault(rf1Topic(), 0);
        if (expectRf1Loss) {
            // Only the partitions that lived on the destroyed broker are gone --
            // the topic has six spread over three machines, so roughly a third.
            // "All of it" would be the wrong claim and the wrong number.
            int lost = rf1Acked - readable.get(rf1Topic());
            failures += check(readable.get(rf1Topic()) < rf1Acked,
                    "RF=1: " + lost + " of " + rf1Acked + " acknowledged records are gone for good --"
                            + " the partitions that lived on that broker had no second copy."
                            + " This is the control, and the reason for the other row");
        } else {
            failures += check(readable.get(rf1Topic()) >= rf1Acked,
                    "RF=1: still readable too (" + readable.get(rf1Topic()) + "/" + rf1Acked
                            + ") -- the process died, its disk did not");
        }
        System.out.println();
        return failures;
    }

    // ------------------------------------------------------------------ parts

    private void create(Admin admin, String topic, short rf, int minIsr) throws Exception {
        NewTopic spec = new NewTopic(topic, properties.partitions(), rf);
        spec.configs(Map.of(
                TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, Integer.toString(minIsr),
                TopicConfig.UNCLEAN_LEADER_ELECTION_ENABLE_CONFIG, "false"));
        try {
            admin.createTopics(List.of(spec)).all().get();
        } catch (ExecutionException e) {
            if (!(e.getCause() instanceof org.apache.kafka.common.errors.TopicExistsException)) {
                throw e;
            }
        }
    }

    private int produce(String topic) {
        int acked = 0;
        try (KafkaProducer<String, String> producer = producer()) {
            List<java.util.concurrent.Future<org.apache.kafka.clients.producer.RecordMetadata>> sent =
                    new ArrayList<>();
            for (int i = 0; i < properties.recordsPerPhase(); i++) {
                sent.add(producer.send(new ProducerRecord<>(topic, "d-" + i, "d-" + i)));
            }
            for (var future : sent) {
                try {
                    future.get(properties.writeTimeoutMs() * 2L, TimeUnit.MILLISECONDS);
                    acked++;
                } catch (Exception ignored) {
                    // Counted by omission; the seed step's job is the acked total.
                }
            }
        }
        return acked;
    }

    private int consume(String topic) {
        int count = 0;
        try (KafkaConsumer<String, String> consumer = consumer()) {
            var infos = consumer.partitionsFor(topic, Duration.ofSeconds(15));
            if (infos == null || infos.isEmpty()) {
                return 0;
            }
            List<TopicPartition> assignment = new ArrayList<>();
            for (var info : infos) {
                assignment.add(new TopicPartition(topic, info.partition()));
            }
            consumer.assign(assignment);
            consumer.seekToBeginning(assignment);
            long deadline = System.nanoTime() + Duration.ofMillis(properties.readTimeoutMs()).toNanos();
            while (System.nanoTime() < deadline) {
                ConsumerRecords<String, String> batch = consumer.poll(Duration.ofMillis(500));
                if (batch.isEmpty() && count > 0) {
                    break;
                }
                for (ConsumerRecord<String, String> ignored : batch) {
                    count++;
                }
            }
        } catch (Exception e) {
            // An unreadable topic counts as zero readable, which is the answer.
        }
        return count;
    }

    private Path statePath() {
        return Path.of(properties.stateFile()).resolveSibling("durability.tsv");
    }

    private void writeState(Map<String, Integer> acked) throws IOException {
        Path path = statePath();
        if (path.getParent() != null && !Files.isDirectory(path.getParent())) {
            return;
        }
        List<String> lines = new ArrayList<>();
        acked.forEach((topic, n) -> lines.add(topic + "\t" + n));
        Files.write(path, lines, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
    }

    private Map<String, Integer> readState() throws IOException {
        Path path = statePath();
        Map<String, Integer> acked = new LinkedHashMap<>();
        if (!Files.exists(path)) {
            return acked;
        }
        for (String line : Files.readAllLines(path)) {
            String[] f = line.split("\t", -1);
            if (f.length == 2) {
                acked.put(f[0], Integer.parseInt(f[1]));
            }
        }
        return acked;
    }

    private static String value(Config config, String name) {
        var entry = config.get(name);
        return entry == null ? null : entry.value();
    }

    private static int check(boolean ok, String claim) {
        System.out.println((ok ? "  PASS  " : "  FAIL  ") + claim);
        return ok ? 0 : 1;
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
}
