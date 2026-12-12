package com.frauddetection.gateway.kafka.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.frauddetection.gateway.domain.TransactionEvent;

/**
 * Dedicated mapper so the wire format does not depend on Spring Boot's shared ObjectMapper
 * customisations. Values are sent as plain JSON strings (no Spring type-id headers).
 */
public final class EventJson {
    private static final ObjectMapper MAPPER = JsonMapper.builder().build();

    private EventJson() {}

    public static String toJson(TransactionEvent event) {
        try {
            return MAPPER.writeValueAsString(event);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialise transaction event " + event.transactionId(), e);
        }
    }
}
