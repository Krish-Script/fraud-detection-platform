package com.frauddetection.gateway.kafka.producer;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.ConfigResource;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

/** {@link TopicInspector} using the Kafka Admin API against the same bootstrap servers as the producer. */
@Component
@ConditionalOnProperty(prefix = "replay", name = "enabled", havingValue = "true")
public class KafkaTopicInspector implements TopicInspector {
    private final KafkaAdmin kafkaAdmin;
    private final long timeoutSeconds;

    public KafkaTopicInspector(KafkaAdmin kafkaAdmin,
                               @org.springframework.beans.factory.annotation.Value("${replay.admin-timeout-seconds:30}") long timeoutSeconds) {
        this.kafkaAdmin = kafkaAdmin;
        this.timeoutSeconds = timeoutSeconds;
    }

    @Override
    public TopicState inspect(String topic) {
        try (Admin admin = Admin.create(kafkaAdmin.getConfigurationProperties())) {
            TopicDescription desc = admin.describeTopics(List.of(topic)).allTopicNames()
                    .get(timeoutSeconds, TimeUnit.SECONDS).get(topic);
            ConfigResource res = new ConfigResource(ConfigResource.Type.TOPIC, topic);
            Config cfg = admin.describeConfigs(List.of(res)).all().get(timeoutSeconds, TimeUnit.SECONDS).get(res);
            TopicPartition tp = new TopicPartition(topic, 0);
            long end = admin.listOffsets(Map.of(tp, OffsetSpec.latest())).partitionResult(tp)
                    .get(timeoutSeconds, TimeUnit.SECONDS).offset();
            return new TopicState(desc.partitions().size(), value(cfg, "retention.ms"), value(cfg, "retention.bytes"), end);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted", e);
        } catch (Exception e) {
            Throwable c = e.getCause() != null ? e.getCause() : e;
            throw new IllegalStateException(c.toString(), e);
        }
    }

    private static String value(Config cfg, String name) {
        return cfg.get(name) == null ? null : cfg.get(name).value();
    }
}
