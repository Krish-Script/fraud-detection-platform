package com.frauddetection.gateway.persistence.mongo;

import java.util.Optional;

public interface PredictionStore {
    /**
     * @throws DocumentIntegrityException if a document exists but is not a complete terminal document
     * @throws RuntimeException           if the store cannot be read
     */
    Optional<ScoredTransaction> find(String transactionId);

    /** Atomic insert. @return true only if THIS call created the document; never overwrites. */
    boolean insertIfAbsent(ScoredTransaction tx);
}
