package com.frauddetection.gateway.kafka.producer;

import java.util.concurrent.CompletableFuture;

/** Narrow seam over the Kafka producer so replay logic is testable without a broker. */
public interface EventSender {
    record SendAck(int partition, long offset) {}

    /** Throws if the producer is not configured as the contract requires (idempotent, acks=all). */
    void verifyConfiguration();

    /** Never throws synchronously: failures arrive through the returned future. */
    CompletableFuture<SendAck> send(String topic, String key, String json);

    void flush();
}
