package com.frauddetection.gateway.scoring;

public interface ScoringClient {
    /** @throws IllegalStateException if the service is unreachable or its body is not the contract's */
    ModelPins health();

    /** Sends exactly these bytes. */
    ScoreResult score(byte[] rawValue);
}
