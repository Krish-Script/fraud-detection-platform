package com.frauddetection.gateway.orchestration;

/** Why the consumer stopped without committing. Exit codes are what the operator sees from {@code java -jar}. */
public enum StopReason {
    VERSION_MISMATCH(2),
    SCORING_UNAVAILABLE(3),
    INVALID_BREAKER(4),
    SCORING_CONTRACT(5),
    RESPONSE_ID_MISMATCH(5),
    PIN_MISMATCH(5),
    UNSAFE_RECORD_ACCEPTED(5),
    RECORD_CONFLICT(6),
    DOCUMENT_INTEGRITY(6),
    STORE_UNAVAILABLE(7),
    KAFKA_FAILURE(8),
    COMMIT_FAILED(8),
    PREFLIGHT_FAILED(9);

    private final int exitCode;

    StopReason(int exitCode) {
        this.exitCode = exitCode;
    }

    public int exitCode() {
        return exitCode;
    }
}
