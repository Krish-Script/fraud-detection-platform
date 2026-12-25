package com.frauddetection.gateway.kafka.consumer;

import java.util.List;

/** The consumer operations the loop needs. */
public interface RecordSource extends AutoCloseable {
    /** May return an empty list. */
    List<FeatureRecord> poll();

    /** Synchronously commits {@code processed.offset() + 1}. */
    void commit(FeatureRecord processed);

    /** Thread-safe: makes a blocked {@link #poll()} return or throw. */
    void wakeup();

    @Override
    void close();
}
