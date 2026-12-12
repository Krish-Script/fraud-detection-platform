// services\transaction-gateway-java\src\main\java\com\frauddetection\gateway\domain\TransactionEvent.java
package com.frauddetection.gateway.domain;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import java.util.regex.Pattern;

/**
 * The {@code transaction.events} wire payload, field-for-field as in
 * inter_service_data_contract.md section 1/3 (schema_version 1.0.0).
 *
 * <p>Nothing else may be added here: {@code isFraud}, {@code ProductCD}, {@code card6} and every
 * V/C/D/M/id_ column are excluded by contract (and the label by methodology lock 1).
 *
 * <p>"Required, nullable" fields ({@code card2, card3, card5, addr1, addr2, card4}) are boxed and
 * serialised as an explicit JSON {@code null} ({@link JsonInclude.Include#ALWAYS}); the key is never
 * omitted. {@code card1} is a primitive {@code int}: it cannot be null.
 */
@JsonInclude(JsonInclude.Include.ALWAYS)
@JsonPropertyOrder({
        "schema_version", "event_id", "transaction_id", "transaction_dt", "event_published_at_utc",
        "transaction_amt", "card1", "card2", "card3", "card5", "addr1", "addr2", "card4",
        "identity_metadata_present"
})
public record TransactionEvent(
        @JsonProperty("schema_version") String schemaVersion,
        @JsonProperty("event_id") String eventId,
        @JsonProperty("transaction_id") String transactionId,
        @JsonProperty("transaction_dt") long transactionDt,
        @JsonProperty("event_published_at_utc") String eventPublishedAtUtc,
        @JsonProperty("transaction_amt") double transactionAmt,
        @JsonProperty("card1") int card1,
        @JsonProperty("card2") Integer card2,
        @JsonProperty("card3") Integer card3,
        @JsonProperty("card5") Integer card5,
        @JsonProperty("addr1") Integer addr1,
        @JsonProperty("addr2") Integer addr2,
        @JsonProperty("card4") String card4,
        @JsonProperty("identity_metadata_present") boolean identityMetadataPresent) {

    public static final String SCHEMA_VERSION = "1.0.0";

    private static final Pattern UUID_TEXT =
            Pattern.compile("[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}");
    private static final Pattern UTC_TIMESTAMP =
            Pattern.compile("\\d{4}-\\d{2}-\\d{2}T\\d{2}:\\d{2}:\\d{2}(\\.\\d{1,9})?Z");
    private static final Pattern SEMVER = Pattern.compile("\\d+\\.\\d+\\.\\d+");

    /** Fail-closed wire invariants (contract section 3). Never coerces or defaults. */
    public TransactionEvent {
        if (schemaVersion == null || !SEMVER.matcher(schemaVersion).matches()) {
            throw new IllegalArgumentException("schema_version must be MAJOR.MINOR.PATCH: " + schemaVersion);
        }
        if (eventId == null || !UUID_TEXT.matcher(eventId).matches()) {
            throw new IllegalArgumentException("event_id must be a UUID string: " + eventId);
        }
        if (transactionId == null || transactionId.isEmpty()) {
            throw new IllegalArgumentException("transaction_id must be a non-empty string");
        }
        if (eventPublishedAtUtc == null || !UTC_TIMESTAMP.matcher(eventPublishedAtUtc).matches()) {
            throw new IllegalArgumentException(
                    "event_published_at_utc must be ISO-8601 UTC YYYY-MM-DDTHH:MM:SS[.f{1,9}]Z: " + eventPublishedAtUtc);
        }
        if (!Double.isFinite(transactionAmt)) {
            throw new IllegalArgumentException("transaction_amt must be finite: " + transactionAmt);
        }
    }
}
