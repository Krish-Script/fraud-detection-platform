package com.frauddetection.gateway.orchestration;

import com.frauddetection.gateway.kafka.consumer.FeatureRecord;
import com.frauddetection.gateway.persistence.mongo.DocumentIntegrityException;
import com.frauddetection.gateway.persistence.mongo.PredictionStore;
import com.frauddetection.gateway.persistence.mongo.ScoredTransaction;
import com.frauddetection.gateway.scoring.ModelPins;
import com.frauddetection.gateway.scoring.ScoreResult;
import com.frauddetection.gateway.scoring.ScoringClient;
import java.time.Clock;
import java.time.temporal.ChronoUnit;
import java.util.Optional;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Decides what happens to one record. Returning means "safe to commit"; throwing
 * {@link ScoringStopException} means "stop, do not commit".
 */
public final class ScoringOrchestrator {
    public enum Outcome { PERSISTED, FAST_PATH, SKIPPED_422 }

    private static final Logger log = LoggerFactory.getLogger(ScoringOrchestrator.class);

    private final PredictionStore store;
    private final ScoringClient client;
    private final ModelPins pins;
    private final DecisionRule rule;
    private final int maxConsecutive422;
    private final Clock clock;
    private final ScoringCounters counters;
    private int consecutive422;

    public ScoringOrchestrator(PredictionStore store, ScoringClient client, ModelPins pins, DecisionRule rule,
                               int maxConsecutive422, Clock clock, ScoringCounters counters) {
        if (maxConsecutive422 < 1) throw new IllegalArgumentException("max-consecutive-422 must be >= 1");
        this.store = store;
        this.client = client;
        this.pins = pins;
        this.rule = rule;
        this.maxConsecutive422 = maxConsecutive422;
        this.clock = clock;
        this.counters = counters;
    }

    public Outcome process(FeatureRecord record) {
        counters.consumed++;
        byte[] raw = record.value() == null ? new byte[0] : record.value();
        String where = record.topic() + "-" + record.partition() + "@" + record.offset();
        RawVector vector = RawVector.inspect(raw);

        if (vector.safe()) {
            Optional<ScoredTransaction> existing = find(vector.transactionId());
            if (existing.isPresent()) {
                requireSame(existing.get(), vector, where);
                return Outcome.FAST_PATH;
            }
        }

        ScoreResult result = client.score(raw);
        if (result instanceof ScoreResult.Invalid invalid) {
            consecutive422++;
            if (consecutive422 >= maxConsecutive422) {
                throw stop(StopReason.INVALID_BREAKER, where + ": " + consecutive422
                        + " consecutive 422 responses; this record is NOT committed. Last detail: " + invalid.detail());
            }
            counters.skipped422++;
            log.warn("422 skip at {} ({} consecutive): {}", where, consecutive422, invalid.detail());
            return Outcome.SKIPPED_422;
        }
        if (result instanceof ScoreResult.VersionMismatch m) {
            throw stop(StopReason.VERSION_MISMATCH, where + ": " + m.detail());
        }
        if (result instanceof ScoreResult.Unavailable u) {
            throw stop(StopReason.SCORING_UNAVAILABLE, where + ": " + u.detail());
        }
        if (result instanceof ScoreResult.Violation v) {
            throw stop(StopReason.SCORING_CONTRACT, where + ": " + v.detail());
        }
        ScoreResult.Scored scored = (ScoreResult.Scored) result;
        if (!vector.safe()) {
            throw stop(StopReason.UNSAFE_RECORD_ACCEPTED, where + ": the service accepted a record Java cannot "
                    + "identify or fingerprint safely (" + vector.unsafeReason() + ")");
        }
        if (!scored.transactionId().equals(vector.transactionId())) {
            throw stop(StopReason.RESPONSE_ID_MISMATCH, where + ": sent " + vector.transactionId()
                    + ", response names " + scored.transactionId());
        }
        if (!scored.matches(pins)) {
            throw stop(StopReason.PIN_MISMATCH, where + ": response provenance differs from the startup /health");
        }
        counters.scored++;
        persist(record, raw, vector, scored, where);
        return Outcome.PERSISTED;
    }

    /** Call only after the offset commit succeeded. */
    public void committed(Outcome outcome) {
        counters.committed++;
        if (outcome == Outcome.FAST_PATH) counters.fastPath++;
        if (outcome != Outcome.SKIPPED_422) consecutive422 = 0;
    }

    private void persist(FeatureRecord record, byte[] raw, RawVector vector, ScoreResult.Scored scored,
                         String where) {
        VectorContent c;
        try {
            c = VectorContent.of(vector);
        } catch (IllegalArgumentException e) {
            throw stop(StopReason.SCORING_CONTRACT, where + ": accepted by the service but " + e.getMessage());
        }
        ScoredTransaction doc = new ScoredTransaction(vector.transactionId(), c.transactionDt(), c.computedAtUtc(),
                c.schemaVersion(), c.featureContractVersion(), c.frequencyTableVersion(), c.features(), raw.clone(),
                vector.rawSha256(), vector.coreSha256(), scored.fraudProbability(), pins,
                rule.apply(scored.fraudProbability()),
                new ScoredTransaction.Source(record.topic(), record.partition(), record.offset()),
                clock.instant().truncatedTo(ChronoUnit.MILLIS));
        // Never write a document that the fast path would later call corrupt.
        String problem = DocumentConsistency.problem(doc);
        if (problem != null) throw stop(StopReason.SCORING_CONTRACT, where + ": refusing to persist: " + problem);

        if (guard(() -> store.insertIfAbsent(doc))) {
            counters.inserted++;
            return;
        }
        ScoredTransaction other = find(vector.transactionId()).orElseThrow(() -> stop(StopReason.DOCUMENT_INTEGRITY,
                where + ": insert was refused but no document can be read back"));
        requireSame(other, vector, where);
        if (Double.doubleToRawLongBits(other.fraudProbability())
                != Double.doubleToRawLongBits(doc.fraudProbability())
                || !other.decision().equals(doc.decision())) {
            throw stop(StopReason.RECORD_CONFLICT, where + ": a concurrent document for " + vector.transactionId()
                    + " has a different prediction or decision");
        }
    }

    private void requireSame(ScoredTransaction stored, RawVector incoming, String where) {
        String id = incoming.transactionId();
        String problem = DocumentConsistency.problem(stored);
        if (problem != null) {
            throw stop(StopReason.DOCUMENT_INTEGRITY, where + ": stored document " + id + " is inconsistent: " + problem);
        }
        if (!stored.transactionId().equals(id) || !stored.coreSha256().equals(incoming.coreSha256())) {
            throw stop(StopReason.RECORD_CONFLICT, where + ": transaction_id " + id
                    + " is already stored with different content; nothing was overwritten");
        }
        if (!stored.scoring().equals(pins)) {
            throw stop(StopReason.RECORD_CONFLICT, where + ": transaction_id " + id
                    + " was scored under different provenance " + stored.scoring() + "; current " + pins);
        }
    }

    private Optional<ScoredTransaction> find(String transactionId) {
        return guard(() -> store.find(transactionId));
    }

    private static <T> T guard(Supplier<T> call) {
        try {
            return call.get();
        } catch (DocumentIntegrityException e) {
            throw new ScoringStopException(StopReason.DOCUMENT_INTEGRITY, e.getMessage(), e);
        } catch (RuntimeException e) {
            throw new ScoringStopException(StopReason.STORE_UNAVAILABLE, "MongoDB failure: " + e.getMessage(), e);
        }
    }

    private static ScoringStopException stop(StopReason reason, String detail) {
        return new ScoringStopException(reason, detail);
    }
}
