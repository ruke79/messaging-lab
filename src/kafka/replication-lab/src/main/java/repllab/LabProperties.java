/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package repllab;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Everything a run can be told from the outside. */
@ConfigurationProperties(prefix = "replication-lab")
public record LabProperties(
        String bootstrap,
        int brokersDown,
        String stateFile,
        boolean summaryOnly,
        String topicPrefix,
        int partitions,
        int recordsPerPhase,
        int writeTimeoutMs,
        int readTimeoutMs,
        // Durability run: flush | seed | verify. Empty means the RF matrix.
        String step,
        String label,
        boolean expectRf1Loss) {}
