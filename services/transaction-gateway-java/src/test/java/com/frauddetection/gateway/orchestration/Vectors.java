package com.frauddetection.gateway.orchestration;

import java.nio.charset.StandardCharsets;

/** Synthetic feature.vector values in the C++ encoder's key order and compact form. */
public final class Vectors {
    private Vectors() {}

    public static final String STAMP = "2026-09-13T14:02:31.402Z";

    public static String json(String id) {
        return "{\"schema_version\":\"1.0.0\",\"feature_contract_version\":\"1.8\","
                + "\"frequency_table_version\":\"freq-c1.8-a1-dd3be4cac0ce\",\"transaction_id\":\"" + id + "\","
                + "\"transaction_dt\":7519002,\"computed_at_utc\":\"" + STAMP + "\","
                + "\"freq_card1\":0.014221,\"freq_card2\":0.002983,\"freq_card3\":0.041007,"
                + "\"freq_card5\":0.006654,\"freq_addr1\":0.000912,\"freq_addr2\":0.088341,"
                + "\"transaction_amt\":128.5,\"card4\":null,\"identity_info_present\":false,"
                + "\"entity_key_has_missing_component\":false,\"amount_zscore_vs_entity_history\":-0.0,"
                + "\"entity_amount_history_sufficient\":true,\"txn_count_1h\":0,\"txn_count_24h\":3,"
                + "\"entity_has_prior_txn\":true,\"time_since_entity_last_txn_seconds\":4521}";
    }

    public static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }

    public static byte[] vector(String id) {
        return bytes(json(id));
    }
}
