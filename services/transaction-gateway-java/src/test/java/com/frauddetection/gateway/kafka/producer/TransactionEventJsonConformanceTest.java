package com.frauddetection.gateway.kafka.producer;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.frauddetection.gateway.domain.TransactionEvent;
import com.frauddetection.gateway.domain.TransactionRow;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Conformance to inter_service_data_contract.md section 1 and 3 (schema_version 1.0.0). */
class TransactionEventJsonConformanceTest {
    private static final ObjectMapper M = new ObjectMapper();
    private static final String EVENT_ID = "c1a9e2f0-1234-4abc-8def-0123456789ab";
    private static final TransactionEventFactory FACTORY = new TransactionEventFactory(
            Clock.fixed(Instant.parse("2026-09-13T14:02:31.114Z"), ZoneOffset.UTC), () -> EVENT_ID);
    private static final List<String> FIELDS = List.of("schema_version", "event_id", "transaction_id",
            "transaction_dt", "event_published_at_utc", "transaction_amt", "card1", "card2", "card3", "card5",
            "addr1", "addr2", "card4", "identity_metadata_present");

    private static JsonNode json(TransactionRow r) throws Exception {
        return M.readTree(EventJson.toJson(FACTORY.create(r)));
    }

    @Test void contractExampleSerialisesExactly() {
        var row = new TransactionRow(1, "3663549", 7519002, 128.50, 9633, 452, 150, 226, 315, 87, "visa", false);
        assertEquals("{\"schema_version\":\"1.0.0\",\"event_id\":\"" + EVENT_ID + "\",\"transaction_id\":\"3663549\","
                        + "\"transaction_dt\":7519002,\"event_published_at_utc\":\"2026-09-13T14:02:31.114Z\","
                        + "\"transaction_amt\":128.5,\"card1\":9633,\"card2\":452,\"card3\":150,\"card5\":226,\"addr1\":315,"
                        + "\"addr2\":87,\"card4\":\"visa\",\"identity_metadata_present\":false}",
                EventJson.toJson(FACTORY.create(row)));
    }

    @Test void exactlyTheContractFieldsInContractOrderAndNothingElse() throws Exception {
        var row = new TransactionRow(1, "3663549", 7519002, 128.50, 9633, 452, 150, 226, 315, 87, "visa", true);
        List<String> names = new ArrayList<>();
        json(row).fieldNames().forEachRemaining(names::add);
        assertEquals(FIELDS, names);
        for (String excluded : List.of("isFraud", "ProductCD", "card6", "card_type", "TransactionID", "TransactionDT")) {
            assertFalse(names.contains(excluded), excluded);
        }
    }

    @Test void wireTypesMatchContract() throws Exception {
        var n = json(new TransactionRow(1, "3663549", 7519002, 128.50, 9633, 452, 150, 226, 315, 87, "visa", true));
        assertEquals("1.0.0", n.get("schema_version").asText());
        assertTrue(n.get("event_id").isTextual());
        assertTrue(n.get("transaction_id").isTextual());          // string, never a number
        assertTrue(n.get("transaction_dt").isIntegralNumber());
        assertTrue(n.get("event_published_at_utc").asText().matches("\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}(\\.\\d{1,9})?Z"));
        assertTrue(n.get("transaction_amt").isNumber());
        for (String f : List.of("card1", "card2", "card3", "card5", "addr1", "addr2")) {
            assertTrue(n.get(f).isIntegralNumber(), f);
            assertTrue(n.get(f).canConvertToInt(), f);
        }
        assertTrue(n.get("card4").isTextual());
        assertTrue(n.get("identity_metadata_present").isBoolean());
        assertTrue(n.get("identity_metadata_present").booleanValue());
    }

    @Test void nullableFieldsArePresentAsExplicitNullNotOmittedNotZero() throws Exception {
        var n = json(new TransactionRow(1, "7", 100000, 10.0, 5, null, null, null, null, null, null, false));
        for (String f : List.of("card2", "card3", "card5", "addr1", "addr2", "card4")) {
            assertTrue(n.has(f), f + " key must be present");
            assertTrue(n.get(f).isNull(), f + " must be JSON null");
        }
        assertFalse(n.get("card1").isNull());
        assertFalse(n.get("identity_metadata_present").isNull());
        assertTrue(EventJson.toJson(FACTORY.create(
                        new TransactionRow(1, "7", 100000, 10.0, 5, null, null, null, null, null, null, false)))
                .contains("\"card2\":null"));
    }

    @Test void eachNullableFieldCanBeNullIndependently() throws Exception {
        var n = json(new TransactionRow(1, "7", 100000, 10.0, 5, 1, null, 3, null, 5, "mastercard", false));
        assertEquals(1, n.get("card2").intValue()); assertTrue(n.get("card3").isNull());
        assertEquals(3, n.get("card5").intValue()); assertTrue(n.get("addr1").isNull());
        assertEquals(5, n.get("addr2").intValue()); assertEquals("mastercard", n.get("card4").asText());
    }

    @Test void dtIsPreservedAsElapsedSecondsNotConverted() throws Exception {
        assertEquals(86400L, json(new TransactionRow(1, "1", 86400, 1.0, 1, null, null, null, null, null, null, false))
                .get("transaction_dt").longValue());
    }

    @Test void dtAboveInt32StaysAnInteger() throws Exception {
        assertEquals(3_000_000_000L, json(new TransactionRow(1, "1", 3_000_000_000L, 1.0, 1, null, null, null, null, null, null, false))
                .get("transaction_dt").longValue());
    }

    @Test void dtoRejectsNonFiniteAmountBadEventIdAndBadTimestamp() {
        String ts = "2026-09-13T14:02:31.114Z";
        assertThrows(IllegalArgumentException.class, () -> new TransactionEvent("1.0.0", EVENT_ID, "1", 1, ts, Double.NaN, 1, null, null, null, null, null, null, false));
        assertThrows(IllegalArgumentException.class, () -> new TransactionEvent("1.0.0", EVENT_ID, "1", 1, ts, Double.POSITIVE_INFINITY, 1, null, null, null, null, null, null, false));
        assertThrows(IllegalArgumentException.class, () -> new TransactionEvent("1.0.0", "", "1", 1, ts, 1.0, 1, null, null, null, null, null, null, false));
        assertThrows(IllegalArgumentException.class, () -> new TransactionEvent("1.0.0", EVENT_ID, "", 1, ts, 1.0, 1, null, null, null, null, null, null, false));
        assertThrows(IllegalArgumentException.class, () -> new TransactionEvent("1.0.0", EVENT_ID, "1", 1, "2026-09-13 14:02:31", 1.0, 1, null, null, null, null, null, null, false));
        assertThrows(IllegalArgumentException.class, () -> new TransactionEvent("1", EVENT_ID, "1", 1, ts, 1.0, 1, null, null, null, null, null, null, false));
    }
}
