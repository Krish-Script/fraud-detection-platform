package com.frauddetection.gateway.orchestration;

/** Stop consuming; do not commit the current record. */
public class ScoringStopException extends RuntimeException {
    private final StopReason reason;

    public ScoringStopException(StopReason reason, String detail) {
        super(detail);
        this.reason = reason;
    }

    public ScoringStopException(StopReason reason, String detail, Throwable cause) {
        super(detail, cause);
        this.reason = reason;
    }

    public StopReason reason() {
        return reason;
    }
}
