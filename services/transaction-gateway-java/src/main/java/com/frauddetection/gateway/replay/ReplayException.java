package com.frauddetection.gateway.replay;

/** Any condition that must stop the replay. Messages are written for the operator. */
public class ReplayException extends RuntimeException {
    public ReplayException(String message) {
        super(message);
    }

    public ReplayException(String message, Throwable cause) {
        super(message, cause);
    }
}
