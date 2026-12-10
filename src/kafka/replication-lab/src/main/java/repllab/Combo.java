/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package repllab;

import java.util.List;

/**
 * One (replication.factor, min.insync.replicas) pair -- the two settings that
 * together decide what a topic survives.
 *
 * Replication factor alone answers "how many copies"; it does not answer "may I
 * still write". That second question is min.insync.replicas, and the pairs
 * below are chosen so the difference is visible: RF 3 with min 2 and RF 3 with
 * min 3 have identical durability and completely different availability.
 */
public record Combo(int replicationFactor, int minInSync) {

    public static final List<Combo> ALL = List.of(
            new Combo(1, 1),
            new Combo(2, 1),
            new Combo(2, 2),
            new Combo(3, 1),
            new Combo(3, 2),
            new Combo(3, 3));

    public String topic(String prefix) {
        return prefix + "rf" + replicationFactor + "-min" + minInSync;
    }

    public String label() {
        return "RF=" + replicationFactor + " minISR=" + minInSync;
    }
}
