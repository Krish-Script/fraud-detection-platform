package com.frauddetection.gateway.orchestration;

import com.frauddetection.gateway.persistence.mongo.ScoredTransaction;

/**
 * PLACEHOLDER, UNCALIBRATED: flag when probability >= threshold. The threshold is arbitrary and is not derived
 * from any evaluation; choosing a real one is a separate pre-registered experiment.
 */
public record DecisionRule(String ruleId, double threshold) {
    public static final String STATUS = "PLACEHOLDER_UNCALIBRATED";

    public DecisionRule {
        if (ruleId == null || ruleId.isBlank()) throw new IllegalArgumentException("decision rule-id is not set");
        if (!(threshold >= 0.0 && threshold <= 1.0)) {
            throw new IllegalArgumentException("decision threshold must be in [0, 1]");
        }
    }

    static String outcome(double probability, double threshold) {
        return probability >= threshold ? "FLAG" : "PASS";
    }

    ScoredTransaction.Decision apply(double probability) {
        return new ScoredTransaction.Decision(ruleId, threshold, outcome(probability, threshold), STATUS);
    }
}
