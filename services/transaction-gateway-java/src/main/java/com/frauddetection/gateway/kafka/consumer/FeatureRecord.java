package com.frauddetection.gateway.kafka.consumer;

/** One consumed record. {@code value} is the untouched Kafka value and may be null. */
public record FeatureRecord(String topic, int partition, long offset, byte[] value) {}
