package com.frauddetection.gateway.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.record.TimestampType;

/**
 * One consumed record. {@code value} is the untouched Kafka value and may be null. {@code timestamp} and
 * {@code timestampType} are the record's own metadata as consumed; they are used only for stage timing.
 */
public record FeatureRecord(String topic, int partition, long offset, byte[] value,
                            long timestamp, TimestampType timestampType) {

    /** A record without timestamp metadata. */
    public FeatureRecord(String topic, int partition, long offset, byte[] value) {
        this(topic, partition, offset, value, ConsumerRecord.NO_TIMESTAMP, TimestampType.NO_TIMESTAMP_TYPE);
    }
}
