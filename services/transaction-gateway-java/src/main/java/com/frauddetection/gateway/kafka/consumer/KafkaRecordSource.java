package com.frauddetection.gateway.kafka.consumer;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Plain {@link KafkaConsumer} on partition 0 ({@code assign}, manual {@code commitSync} with an explicit
 * offset). Run one instance per group: assign() gives no group coordination.
 */
public final class KafkaRecordSource implements RecordSource {
    private static final Logger log = LoggerFactory.getLogger(KafkaRecordSource.class);
    private static final Duration ADMIN_TIMEOUT = Duration.ofSeconds(30);

    private final KafkaConsumer<byte[], byte[]> consumer;
    private final TopicPartition partition;

    public KafkaRecordSource(String bootstrapServers, String groupId, String topic) {
        this.consumer = new KafkaConsumer<>(config(bootstrapServers, groupId));
        this.partition = new TopicPartition(topic, 0);
        try {
            List<PartitionInfo> partitions = consumer.partitionsFor(topic, ADMIN_TIMEOUT);
            if (partitions == null || partitions.size() != 1) {
                throw new IllegalStateException("topic " + topic + " must exist with exactly 1 partition, found "
                        + (partitions == null ? 0 : partitions.size()));
            }
            consumer.assign(List.of(partition));
            OffsetAndMetadata committed = consumer.committed(Set.of(partition), ADMIN_TIMEOUT).get(partition);
            long position = consumer.position(partition, ADMIN_TIMEOUT);
            log.info("consuming {} group={} committed={} starting_offset={}", partition, groupId,
                    committed == null ? "none" : committed.offset(), position);
        } catch (RuntimeException e) {
            consumer.close();
            throw e;
        }
    }

    private static Map<String, Object> config(String bootstrapServers, String groupId) {
        return Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.GROUP_ID_CONFIG, groupId,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 1,
                ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false,
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
    }

    @Override
    public List<FeatureRecord> poll() {
        List<FeatureRecord> out = new ArrayList<>();
        for (ConsumerRecord<byte[], byte[]> r : consumer.poll(Duration.ofSeconds(1)).records(partition)) {
            out.add(toFeatureRecord(r));
        }
        return out;
    }

    static FeatureRecord toFeatureRecord(ConsumerRecord<byte[], byte[]> r) {
        return new FeatureRecord(r.topic(), r.partition(), r.offset(), r.value(), r.timestamp(), r.timestampType());
    }

    @Override
    public void commit(FeatureRecord processed) {
        consumer.commitSync(Map.of(partition, new OffsetAndMetadata(processed.offset() + 1)));
    }

    @Override
    public void wakeup() {
        consumer.wakeup();
    }

    @Override
    public void close() {
        try {
            consumer.close();
        } catch (RuntimeException e) {
            log.warn("error closing the consumer: {}", e.toString());
        }
    }
}
