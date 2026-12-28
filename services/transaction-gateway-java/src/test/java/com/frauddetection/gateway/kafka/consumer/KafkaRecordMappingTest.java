package com.frauddetection.gateway.kafka.consumer;

import static org.junit.jupiter.api.Assertions.*;

import java.util.Optional;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;

class KafkaRecordMappingTest {

    @Test void keepsTheRecordsOwnTimestampAndType() {
        byte[] value = {1, 2};
        for (TimestampType type : new TimestampType[] {TimestampType.CREATE_TIME, TimestampType.LOG_APPEND_TIME}) {
            var consumed = new ConsumerRecord<byte[], byte[]>("t", 0, 7L, 1_234L, type, -1, value.length,
                    null, value, new RecordHeaders(), Optional.empty());

            FeatureRecord r = KafkaRecordSource.toFeatureRecord(consumed);

            assertEquals(1_234L, r.timestamp());
            assertEquals(type, r.timestampType());
            assertEquals("t", r.topic());
            assertEquals(0, r.partition());
            assertEquals(7L, r.offset());
            assertSame(value, r.value());
        }
    }

    @Test void theShortConstructorMeansNoTimestamp() {
        var r = new FeatureRecord("t", 0, 0, null);
        assertEquals(ConsumerRecord.NO_TIMESTAMP, r.timestamp());
        assertEquals(TimestampType.NO_TIMESTAMP_TYPE, r.timestampType());
    }
}
