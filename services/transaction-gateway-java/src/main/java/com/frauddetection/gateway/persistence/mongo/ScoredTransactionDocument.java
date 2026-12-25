package com.frauddetection.gateway.persistence.mongo;

import com.frauddetection.gateway.scoring.ModelPins;
import java.util.Date;
import java.util.LinkedHashMap;
import java.util.Map;
import org.bson.Document;
import org.bson.types.Binary;

/** BSON mapping of {@link ScoredTransaction}. Reading is strict: nothing is defaulted or coerced. */
public final class ScoredTransactionDocument {
    public static final int DOC_SCHEMA_VERSION = 1;
    public static final String COMPLETE = "COMPLETE";

    private ScoredTransactionDocument() {}

    public static Document toDocument(ScoredTransaction t) {
        ModelPins p = t.scoring();
        return new Document("_id", t.transactionId())
                .append("doc_schema_version", DOC_SCHEMA_VERSION)
                .append("persistence_status", COMPLETE)
                .append("transaction_id", t.transactionId())
                .append("transaction_dt", t.transactionDt())
                .append("computed_at_utc", t.computedAtUtc())
                .append("schema_version", t.schemaVersion())
                .append("feature_contract_version", t.featureContractVersion())
                .append("frequency_table_version", t.frequencyTableVersion())
                .append("features", new Document(new LinkedHashMap<>(t.features())))
                .append("raw_vector", new Binary(t.rawVector()))
                .append("raw_sha256", t.rawSha256())
                .append("core_sha256", t.coreSha256())
                .append("fraud_probability", t.fraudProbability())
                .append("scoring", new Document("model_id", p.modelId())
                        .append("model_sha256", p.modelSha256())
                        .append("feature_contract_version", p.featureContractVersion())
                        .append("frequency_table_version", p.frequencyTableVersion())
                        .append("frequency_table_sha256", p.frequencyTableSha256())
                        .append("scoring_schema_version", p.scoringSchemaVersion()))
                .append("decision", new Document("rule_id", t.decision().ruleId())
                        .append("threshold", t.decision().threshold())
                        .append("outcome", t.decision().outcome())
                        .append("status", t.decision().status()))
                .append("source", new Document("topic", t.source().topic())
                        .append("partition", t.source().partition())
                        .append("offset", t.source().offset()))
                .append("first_persisted_at", Date.from(t.firstPersistedAt()));
    }

    public static ScoredTransaction fromDocument(Document d) {
        String id = req(d, "_id", String.class);
        if (req(d, "doc_schema_version", Integer.class) != DOC_SCHEMA_VERSION) {
            throw bad(id, "unsupported doc_schema_version");
        }
        if (!COMPLETE.equals(req(d, "persistence_status", String.class))) {
            throw bad(id, "persistence_status is not COMPLETE");
        }
        if (!id.equals(req(d, "transaction_id", String.class))) throw bad(id, "transaction_id differs from _id");
        Document f = req(d, "features", Document.class);
        Map<String, Object> features = new LinkedHashMap<>(f);
        Document s = req(d, "scoring", Document.class);
        Document dec = req(d, "decision", Document.class);
        Document src = req(d, "source", Document.class);
        return new ScoredTransaction(
                id,
                req(d, "transaction_dt", Long.class),
                req(d, "computed_at_utc", String.class),
                req(d, "schema_version", String.class),
                req(d, "feature_contract_version", String.class),
                req(d, "frequency_table_version", String.class),
                features,
                req(d, "raw_vector", Binary.class).getData(),
                req(d, "raw_sha256", String.class),
                req(d, "core_sha256", String.class),
                req(d, "fraud_probability", Double.class),
                new ModelPins(req(s, "model_id", String.class), req(s, "model_sha256", String.class),
                        req(s, "feature_contract_version", String.class),
                        req(s, "frequency_table_version", String.class),
                        req(s, "frequency_table_sha256", String.class),
                        req(s, "scoring_schema_version", String.class)),
                new ScoredTransaction.Decision(req(dec, "rule_id", String.class),
                        req(dec, "threshold", Double.class), req(dec, "outcome", String.class),
                        req(dec, "status", String.class)),
                new ScoredTransaction.Source(req(src, "topic", String.class),
                        req(src, "partition", Integer.class), req(src, "offset", Long.class)),
                req(d, "first_persisted_at", Date.class).toInstant());
    }

    private static <T> T req(Document d, String key, Class<T> type) {
        Object v = d.get(key);
        if (!type.isInstance(v)) {
            throw bad(String.valueOf(d.get("_id")), "field " + key + " is missing or not " + type.getSimpleName());
        }
        return type.cast(v);
    }

    private static DocumentIntegrityException bad(String id, String why) {
        return new DocumentIntegrityException("scored_transactions document " + id + ": " + why);
    }
}
