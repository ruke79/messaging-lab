/*
 * Copyright The OpenTelemetry Authors
 * SPDX-License-Identifier: Apache-2.0
 */

package repllab;

/**
 * What one combination did while a given number of brokers were down.
 *
 * {@code acked} and {@code readable} are counted separately on purpose: a topic
 * that accepts writes it cannot later return is the failure worth finding, and
 * only comparing the two numbers finds it.
 */
public record PhaseResult(
        int brokersDown,
        int replicationFactor,
        int minInSync,
        int attempted,
        int acked,
        String writeError,
        int readable,
        String readError) {

    static final String HEADER = "brokersDown\trf\tminIsr\tattempted\tacked\twriteError\treadable\treadError";

    String toLine() {
        return String.join("\t",
                Integer.toString(brokersDown),
                Integer.toString(replicationFactor),
                Integer.toString(minInSync),
                Integer.toString(attempted),
                Integer.toString(acked),
                writeError == null ? "-" : writeError,
                Integer.toString(readable),
                readError == null ? "-" : readError);
    }

    static PhaseResult fromLine(String line) {
        String[] f = line.split("\t", -1);
        return new PhaseResult(
                Integer.parseInt(f[0]), Integer.parseInt(f[1]), Integer.parseInt(f[2]),
                Integer.parseInt(f[3]), Integer.parseInt(f[4]),
                "-".equals(f[5]) ? null : f[5],
                Integer.parseInt(f[6]),
                "-".equals(f[7]) ? null : f[7]);
    }

    /** What an operator reads off the table. */
    String writeVerdict() {
        if (acked == attempted) {
            return "writes OK";
        }
        if (acked == 0) {
            return "writes REFUSED";
        }
        return "writes partial " + acked + "/" + attempted;
    }
}
