package com.frauddetection.gateway.orchestration;

import com.frauddetection.gateway.persistence.mongo.ScoredTransaction;
import java.util.Objects;

/** Internal consistency of a terminal document: everything derived is re-derived from the stored raw bytes. */
final class DocumentConsistency {
    private DocumentConsistency() {}

    /** @return null if consistent, otherwise what is wrong */
    static String problem(ScoredTransaction t) {
        if (!RawVector.sha256Hex(t.rawVector()).equals(t.rawSha256())) return "raw_sha256 does not match raw_vector";
        RawVector raw = RawVector.inspect(t.rawVector());
        if (!raw.safe()) return "stored raw_vector is not safely parseable: " + raw.unsafeReason();
        if (!raw.transactionId().equals(t.transactionId())) return "raw_vector has a different transaction_id";
        if (!raw.coreSha256().equals(t.coreSha256())) return "core_sha256 does not match raw_vector";
        VectorContent c;
        try {
            c = VectorContent.of(raw);
        } catch (IllegalArgumentException e) {
            return "raw_vector: " + e.getMessage();
        }
        if (c.transactionDt() != t.transactionDt()
                || !c.computedAtUtc().equals(t.computedAtUtc())
                || !c.schemaVersion().equals(t.schemaVersion())
                || !c.featureContractVersion().equals(t.featureContractVersion())
                || !c.frequencyTableVersion().equals(t.frequencyTableVersion())
                || !Objects.equals(c.features(), t.features())) {   // Double.equals is bit-exact
            return "typed fields differ from raw_vector";
        }
        double p = t.fraudProbability();
        if (!(p >= 0.0 && p <= 1.0)) return "fraud_probability is not in [0, 1]";
        if (t.scoring() == null || !t.scoring().complete()) return "scoring provenance is incomplete";
        if (!t.scoring().featureContractVersion().equals(t.featureContractVersion())
                || !t.scoring().frequencyTableVersion().equals(t.frequencyTableVersion())) {
            return "scoring provenance versions differ from the vector's";
        }
        ScoredTransaction.Decision d = t.decision();
        if (d.ruleId().isBlank() || !DecisionRule.STATUS.equals(d.status())
                || !(d.threshold() >= 0.0 && d.threshold() <= 1.0)
                || !d.outcome().equals(DecisionRule.outcome(p, d.threshold()))) {
            return "decision metadata is invalid";
        }
        if (t.source().topic().isBlank() || t.source().partition() < 0 || t.source().offset() < 0) {
            return "source metadata is invalid";
        }
        return null;
    }
}
