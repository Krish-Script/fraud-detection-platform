package com.frauddetection.gateway.kafka.producer;

import java.util.Map;
import java.util.concurrent.CompletableFuture;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

/** {@link EventSender} over Spring Boot's auto-configured {@code KafkaTemplate<String,String>}. */
@Component
@ConditionalOnProperty(prefix = "replay", name = "enabled", havingValue = "true")
public class KafkaEventSender implements EventSender {
    private final KafkaTemplate<String, String> template;

    public KafkaEventSender(KafkaTemplate<String, String> template) {
        this.template = template;
    }

    /** Contract 5.2: idempotent producer. Checks the effective config, not just what application.yml says. */
    @Override
    public void verifyConfiguration() {
        Map<String, Object> cfg = template.getProducerFactory().getConfigurationProperties();
        require(cfg, "enable.idempotence", "true");
        Object acks = cfg.get("acks");
        if (acks == null || !(String.valueOf(acks).equals("all") || String.valueOf(acks).equals("-1"))) {
            throw new IllegalStateException("producer acks must be 'all' (was " + acks + ")");
        }
        Object inflight = cfg.get("max.in.flight.requests.per.connection");
        if (inflight != null && Integer.parseInt(String.valueOf(inflight)) > 5) {
            throw new IllegalStateException("max.in.flight.requests.per.connection must be <= 5 for idempotence");
        }
    }

    private static void require(Map<String, Object> cfg, String key, String expected) {
        Object v = cfg.get(key);
        if (v == null || !String.valueOf(v).equalsIgnoreCase(expected)) {
            throw new IllegalStateException("producer property " + key + " must be " + expected + " (was " + v + ")");
        }
    }

    @Override
    public CompletableFuture<SendAck> send(String topic, String key, String json) {
        try {
            return template.send(topic, key, json)
                    .thenApply(r -> new SendAck(r.getRecordMetadata().partition(), r.getRecordMetadata().offset()));
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    @Override
    public void flush() {
        template.flush();
    }
}
