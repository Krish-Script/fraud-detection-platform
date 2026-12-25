package com.frauddetection.gateway.persistence.mongo;

/** A stored document is incomplete or malformed. It is never repaired or overwritten automatically. */
public class DocumentIntegrityException extends RuntimeException {
    public DocumentIntegrityException(String message) {
        super(message);
    }
}
