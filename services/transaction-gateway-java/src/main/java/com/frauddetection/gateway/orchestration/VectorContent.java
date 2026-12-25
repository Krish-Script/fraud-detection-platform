package com.frauddetection.gateway.orchestration;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Typed copy of the contract fields of a safe {@link RawVector}, for storage and comparison. */
record VectorContent(long transactionDt, String computedAtUtc, String schemaVersion,
                     String featureContractVersion, String frequencyTableVersion,
                     Map<String, Object> features) {

    private static final List<String> DOUBLES = List.of("freq_card1", "freq_card2", "freq_card3", "freq_card5",
            "freq_addr1", "freq_addr2", "transaction_amt", "amount_zscore_vs_entity_history");
    private static final List<String> LONGS =
            List.of("txn_count_1h", "txn_count_24h", "time_since_entity_last_txn_seconds");
    private static final List<String> BOOLEANS = List.of("identity_info_present",
            "entity_key_has_missing_component", "entity_amount_history_sufficient", "entity_has_prior_txn");

    /** @throws IllegalArgumentException if a contract field is missing or has the wrong JSON type */
    static VectorContent of(RawVector v) {
        Map<String, Object> in = v.fields();
        Map<String, Object> features = new LinkedHashMap<>();
        for (String n : DOUBLES) features.put(n, get(in, n, Double.class));
        for (String n : LONGS) features.put(n, get(in, n, Long.class));
        for (String n : BOOLEANS) features.put(n, get(in, n, Boolean.class));
        if (!in.containsKey("card4")) throw new IllegalArgumentException("missing field card4");
        Object card4 = in.get("card4");
        if (card4 != null && !(card4 instanceof String)) throw new IllegalArgumentException("card4 is not a string");
        features.put("card4", card4);
        return new VectorContent(get(in, "transaction_dt", Long.class), get(in, "computed_at_utc", String.class),
                get(in, "schema_version", String.class), get(in, "feature_contract_version", String.class),
                get(in, "frequency_table_version", String.class), features);
    }

    private static <T> T get(Map<String, Object> in, String name, Class<T> type) {
        Object v = in.get(name);
        if (!type.isInstance(v)) {
            throw new IllegalArgumentException("field " + name + " is missing or not " + type.getSimpleName());
        }
        return type.cast(v);
    }
}
