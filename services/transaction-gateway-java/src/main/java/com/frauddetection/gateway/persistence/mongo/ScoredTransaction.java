package com.frauddetection.gateway.persistence.mongo;

import com.frauddetection.gateway.scoring.ModelPins;
import java.time.Instant;
import java.util.Map;

/**
 * One terminal document of {@code scored_transactions}. There is deliberately no label field.
 *
 * @param features the 16 model-input fields: Double, Long, Boolean, String or (card4 only) null
 */
public record ScoredTransaction(
        String transactionId,
        long transactionDt,
        String computedAtUtc,
        String schemaVersion,
        String featureContractVersion,
        String frequencyTableVersion,
        Map<String, Object> features,
        byte[] rawVector,
        String rawSha256,
        String coreSha256,
        double fraudProbability,
        ModelPins scoring,
        Decision decision,
        Source source,
        Instant firstPersistedAt) {

    public record Decision(String ruleId, double threshold, String outcome, String status) {}

    public record Source(String topic, int partition, long offset) {}
}
