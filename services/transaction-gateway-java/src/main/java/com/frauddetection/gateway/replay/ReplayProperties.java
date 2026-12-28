package com.frauddetection.gateway.replay;

import org.springframework.boot.context.properties.ConfigurationProperties;

/** Bound from the {@code replay.*} keys in application.yml. */
@ConfigurationProperties(prefix = "replay")
public record ReplayProperties(
        boolean enabled,
        boolean dryRun,
        String transactionCsv,
        String identityCsv,
        long minTransactionDt,
        long maxTransactionDt,
        Long expectedRowCount,
        String topic,
        int publishTimeoutSeconds,
        int adminTimeoutSeconds,
        int maxInFlight,
        double ratePerSecond) {

    void validate() {
        if (transactionCsv == null || transactionCsv.isBlank()) throw new ReplayException("replay.transaction-csv is not set");
        if (identityCsv == null || identityCsv.isBlank()) throw new ReplayException("replay.identity-csv is not set");
        if (topic == null || topic.isBlank()) throw new ReplayException("replay.topic is not set");
        if (minTransactionDt > maxTransactionDt) throw new ReplayException("replay.min-transaction-dt > max-transaction-dt");
        if (publishTimeoutSeconds <= 0 || adminTimeoutSeconds <= 0) throw new ReplayException("replay timeouts must be > 0");
        if (maxInFlight <= 0) throw new ReplayException("replay.max-in-flight must be > 0");
        if (!Double.isFinite(ratePerSecond) || ratePerSecond < 0) {
            throw new ReplayException("replay.rate-per-second must be a finite number >= 0 (0 = unpaced), was " + ratePerSecond);
        }
    }
}
