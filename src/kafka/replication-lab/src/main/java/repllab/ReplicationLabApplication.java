/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package repllab;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.ConfigurableApplicationContext;

/**
 * How many replicas does a topic need?
 *
 * Chapter 7 answers that with a rule of thumb -- three, usually -- and the more
 * useful half of the answer is why, which is a table nobody writes down: for
 * each (replication.factor, min.insync.replicas) pair, what still works when
 * one broker is gone, and when two are.
 *
 * This lab produces that table by doing it. Each run is one phase, told by
 * REPLICATION_LAB_BROKERS_DOWN how many brokers the runner has stopped, and
 * every phase appends its rows to a shared file so the last one can print the
 * whole matrix. The lab never stops a broker itself.
 *
 *   ./src/kafka/replication-lab.sh matrix
 */
@SpringBootApplication
@EnableConfigurationProperties(LabProperties.class)
public class ReplicationLabApplication implements CommandLineRunner {

    private final ReplicationProbe probe;
    private final DurabilityProbe durability;
    private final LabProperties properties;
    private final ConfigurableApplicationContext context;

    public ReplicationLabApplication(ReplicationProbe probe, DurabilityProbe durability,
            LabProperties properties, ConfigurableApplicationContext context) {
        this.probe = probe;
        this.durability = durability;
        this.properties = properties;
        this.context = context;
    }

    public static void main(String[] args) {
        SpringApplication.run(ReplicationLabApplication.class, args);
    }

    @Override
    public void run(String... args) throws Exception {
        String step = properties.step() == null ? "" : properties.step().trim();
        if (!step.isEmpty()) {
            int failures = switch (step) {
                case "flush" -> durability.reportFlushSettings();
                case "seed" -> durability.seed();
                case "verify" -> durability.verify(properties.label(), properties.expectRf1Loss());
                default -> {
                    System.err.println("unknown step '" + step + "'; one of flush, seed, verify");
                    yield 2;
                }
            };
            final int code = failures;
            System.exit(SpringApplication.exit(context, () -> code));
            return;
        }

        if (properties.summaryOnly()) {
            printMatrix(readState());
            System.exit(SpringApplication.exit(context, () -> 0));
            return;
        }

        int down = properties.brokersDown();
        if (down == 0) {
            probe.createTopics();
        }
        System.out.printf("phase: %d broker(s) deliberately down%n%n", down);

        List<PhaseResult> results = probe.probe();
        for (PhaseResult result : results) {
            System.out.printf("  RF=%d minISR=%d   %-16s acked %2d/%-2d  readable %3d  %s%n",
                    result.replicationFactor(), result.minInSync(), result.writeVerdict(),
                    result.acked(), result.attempted(), result.readable(),
                    result.writeError() == null ? "" : "(" + result.writeError() + ")");
        }
        appendState(results);
        System.exit(SpringApplication.exit(context, () -> 0));
    }

    private void appendState(List<PhaseResult> results) throws IOException {
        Path path = Path.of(properties.stateFile());
        if (path.getParent() != null && !Files.isDirectory(path.getParent())) {
            // No mounted state directory: one phase still prints its own rows.
            return;
        }
        List<String> lines = new ArrayList<>();
        if (!Files.exists(path)) {
            lines.add(PhaseResult.HEADER);
        }
        results.forEach(r -> lines.add(r.toLine()));
        Files.write(path, lines, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }

    private List<PhaseResult> readState() throws IOException {
        Path path = Path.of(properties.stateFile());
        if (!Files.exists(path)) {
            return List.of();
        }
        List<PhaseResult> results = new ArrayList<>();
        for (String line : Files.readAllLines(path)) {
            if (line.isBlank() || line.startsWith("brokersDown")) {
                continue;
            }
            results.add(PhaseResult.fromLine(line));
        }
        return results;
    }

    /** The decision table, and the three claims it is worth checking. */
    private void printMatrix(List<PhaseResult> all) {
        if (all.isEmpty()) {
            System.out.println("no results were recorded; run the phases first");
            return;
        }
        List<Integer> phases = all.stream().map(PhaseResult::brokersDown).distinct().sorted().toList();

        System.out.println("How many replicas does this topic need?");
        System.out.println();
        System.out.printf("  %-18s", "topic settings");
        for (int phase : phases) {
            System.out.printf("  %-34s", phase + " broker(s) down");
        }
        System.out.println();
        System.out.printf("  %-18s", "------------------");
        for (int ignored : phases) {
            System.out.printf("  %-34s", "----------------------------------");
        }
        System.out.println();

        Map<String, List<PhaseResult>> byCombo = new LinkedHashMap<>();
        for (Combo combo : Combo.ALL) {
            byCombo.put(combo.label(), all.stream()
                    .filter(r -> r.replicationFactor() == combo.replicationFactor()
                            && r.minInSync() == combo.minInSync())
                    .toList());
        }

        int failures = 0;
        for (Map.Entry<String, List<PhaseResult>> entry : byCombo.entrySet()) {
            System.out.printf("  %-18s", entry.getKey());
            for (int phase : phases) {
                PhaseResult result = entry.getValue().stream()
                        .filter(r -> r.brokersDown() == phase).findFirst().orElse(null);
                System.out.printf("  %-34s", result == null ? "-" : cell(result, entry.getValue(), phase));
            }
            System.out.println();
        }

        System.out.println();
        // The three statements chapter 7 makes about this choice, checked
        // against what was actually measured rather than restated.
        failures += check(all, 1, 1, 1,
                "RF=1 loses something the moment any broker goes: its partitions have nowhere else to be");
        failures += check(all, 2, 2, 1,
                "RF=2 with minISR=2 degrades on one failure: every partition that had a replica there stops taking writes");
        failures += check(all, 3, 2, 1,
                "RF=3 with minISR=2 rides out one failure with no degradation at all");
        failures += check(all, 3, 3, 1,
                "RF=3 with minISR=3 has no headroom: one failure and every partition refuses writes");

        final int failed = failures;
        System.out.println();
        System.out.println("------------------------------------------------------------");
        if (failures == 0) {
            System.out.println("RESULT: all checks passed.");
            System.out.println();
            System.out.println("Replication factor decides how many copies exist; min.insync.replicas");
            System.out.println("decides whether you may still write. RF=3 with minISR=2 is the only row");
            System.out.println("above that survives a broker with no degradation at all -- which is what");
            System.out.println("chapter 7's rule of thumb is, once the table is in front of you.");
            System.out.println();
            System.out.println("Read \"unreadable\" as \"not right now\": these brokers were stopped, not");
            System.out.println("destroyed, so those records come back when they do. RF is the insurance");
            System.out.println("against the time they do not.");
        } else {
            System.out.println("RESULT: " + failures + " check(s) failed.");
        }
        System.exit(SpringApplication.exit(context, () -> failed == 0 ? 0 : 1));
    }

    /**
     * One cell: what writes did, and how many acked records cannot be read
     * right now.
     *
     * Deliberately not called "lost". These brokers are stopped, not destroyed:
     * a partition whose replicas are all on stopped brokers is unreadable until
     * they come back, and then it is readable again. It becomes real loss only
     * if that disk never returns -- which is the whole argument for a
     * replication factor above one, but it is a different sentence.
     */
    private static String cell(PhaseResult result, List<PhaseResult> history, int phase) {
        int ackedSoFar = history.stream()
                .filter(r -> r.brokersDown() <= phase)
                .mapToInt(PhaseResult::acked).sum();
        String missing = result.readable() < ackedSoFar
                ? "  " + (ackedSoFar - result.readable()) + " unreadable"
                : "";
        String reads = result.readError() != null ? "reads " + result.readError() : "reads OK";
        return result.writeVerdict() + ", " + reads + missing;
    }

    private static int check(List<PhaseResult> all, int rf, int minIsr, int phase, String claim) {
        PhaseResult result = all.stream()
                .filter(r -> r.replicationFactor() == rf && r.minInSync() == minIsr && r.brokersDown() == phase)
                .findFirst().orElse(null);
        if (result == null) {
            System.out.println("  SKIP  " + claim + " (phase " + phase + " was not run)");
            return 0;
        }
        boolean ok;
        if (rf == 1) {
            // Either some writes had no partition to land on, or records that
            // were acked earlier are no longer readable. Both are "lost"; which
            // one shows up depends on where the partitions happened to sit.
            int ackedBefore = all.stream()
                    .filter(r -> r.replicationFactor() == rf && r.minInSync() == minIsr && r.brokersDown() < phase)
                    .mapToInt(PhaseResult::acked).sum();
            ok = result.acked() < result.attempted() || result.readable() < ackedBefore;
        } else if (minIsr == rf && rf == 3) {
            // Every partition of an RF=3 topic on a three-broker cluster holds a
            // replica on every broker, so losing one takes them all below the
            // minimum at once. Nothing gets through.
            ok = result.acked() == 0;
        } else if (minIsr == rf) {
            // RF=2 on three brokers is different: a partition is on two of the
            // three, so one failure leaves some partitions untouched and stops
            // the rest. Degraded, not dead -- and the first version of this
            // check asserted "REFUSED" and failed on a perfectly correct run.
            ok = result.acked() > 0 && result.acked() < result.attempted();
        } else {
            ok = result.acked() == result.attempted();
        }
        System.out.println((ok ? "  PASS  " : "  FAIL  ") + claim);
        return ok ? 0 : 1;
    }
}
