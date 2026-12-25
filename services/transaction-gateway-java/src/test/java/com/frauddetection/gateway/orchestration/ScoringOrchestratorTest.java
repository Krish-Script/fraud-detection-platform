package com.frauddetection.gateway.orchestration;

import static com.frauddetection.gateway.orchestration.Vectors.STAMP;
import static com.frauddetection.gateway.orchestration.Vectors.bytes;
import static com.frauddetection.gateway.orchestration.Vectors.json;
import static com.frauddetection.gateway.orchestration.Vectors.vector;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.frauddetection.gateway.kafka.consumer.FeatureRecord;
import com.frauddetection.gateway.orchestration.ScoringOrchestrator.Outcome;
import com.frauddetection.gateway.persistence.mongo.DocumentIntegrityException;
import com.frauddetection.gateway.persistence.mongo.ScoredTransaction;
import com.frauddetection.gateway.scoring.ModelPins;
import com.frauddetection.gateway.scoring.ScoreResult;
import org.junit.jupiter.api.Test;

class ScoringOrchestratorTest {

    private final Fakes.Store store = new Fakes.Store();
    private final Fakes.Client client = new Fakes.Client();
    private final ScoringCounters counters = new ScoringCounters();
    private final ScoringOrchestrator orchestrator = Fakes.orchestrator(store, client, counters);
    private long offset;

    private Outcome process(byte[] value) {
        return orchestrator.process(new FeatureRecord("t", 0, offset++, value));
    }

    private StopReason stopFor(byte[] value) {
        return assertThrows(ScoringStopException.class, () -> process(value)).reason();
    }

    private ScoredTransaction persisted(String id) {
        assertEquals(Outcome.PERSISTED, process(vector(id)));
        client.sent.clear();
        return store.docs.get(id);
    }

    // ---- lookup matrix

    @Test
    void noDocumentScoresTheExactBytesAndInserts() {
        byte[] raw = vector("1");
        assertEquals(Outcome.PERSISTED, process(raw));
        assertArrayEquals(raw, client.sent.get(0));
        ScoredTransaction d = store.docs.get("1");
        assertArrayEquals(raw, d.rawVector());
        assertEquals("PASS", d.decision().outcome());
        assertEquals("PLACEHOLDER_UNCALIBRATED", d.decision().status());
        assertEquals("tablesha", d.scoring().frequencyTableSha256());
    }

    @Test
    void completeMatchingDocumentSkipsPythonEvenIfOnlyTheTimestampChanged() {
        ScoredTransaction before = persisted("1");
        assertEquals(Outcome.FAST_PATH, process(vector("1")));
        assertEquals(Outcome.FAST_PATH, process(bytes(json("1").replace(STAMP, "2027-01-01T00:00:00Z"))));
        assertEquals(0, client.sent.size());
        assertEquals(before, store.docs.get("1"));
    }

    @Test
    void sameIdWithChangedFeaturesStopsWithoutOverwriting() {
        ScoredTransaction before = persisted("1");
        assertEquals(StopReason.RECORD_CONFLICT, stopFor(bytes(json("1").replace("128.5", "999.5"))));
        assertEquals(0, client.sent.size());
        assertEquals(before, store.docs.get("1"));
    }

    @Test
    void sameIdWithAWrongVersionOrNaNNeverUsesTheShortcutToCommit() {
        persisted("1");
        assertEquals(StopReason.RECORD_CONFLICT,
                stopFor(bytes(json("1").replace("freq-c1.8-a1-dd3be4cac0ce", "other-table"))));
        client.queued.add(new ScoreResult.Invalid("NaN"));
        assertEquals(Outcome.SKIPPED_422, process(bytes(json("1").replace("128.5", "NaN"))));
        assertEquals(1, client.sent.size(), "the unsafe record went to Python");
    }

    @Test
    void differentProvenanceStops() {
        ScoredTransaction d = persisted("1");
        ModelPins p = d.scoring();
        store.docs.put("1", with(d, d.rawVector(), d.fraudProbability(), new ModelPins(p.modelId(), "OTHER",
                p.featureContractVersion(), p.frequencyTableVersion(), p.frequencyTableSha256(),
                p.scoringSchemaVersion())));
        assertEquals(StopReason.RECORD_CONFLICT, stopFor(vector("1")));
        store.docs.put("1", with(d, d.rawVector(), d.fraudProbability(), new ModelPins(p.modelId(), p.modelSha256(),
                p.featureContractVersion(), p.frequencyTableVersion(), "OTHER", p.scoringSchemaVersion())));
        assertEquals(StopReason.RECORD_CONFLICT, stopFor(vector("1")));
        assertEquals(0, client.sent.size());
    }

    @Test
    void corruptedDocumentStops() {
        ScoredTransaction d = persisted("1");
        byte[] tampered = bytes(json("1").replace("128.5", "1.5"));
        store.docs.put("1", with(d, tampered, d.fraudProbability(), d.scoring()));
        assertEquals(StopReason.DOCUMENT_INTEGRITY, stopFor(vector("1")));
        store.docs.put("1", with(d, d.rawVector(), Double.NaN, d.scoring()));
        assertEquals(StopReason.DOCUMENT_INTEGRITY, stopFor(vector("1")));
        store.docs.put("1", with(d, d.rawVector(), 0.9, d.scoring())); // decision still says PASS
        assertEquals(StopReason.DOCUMENT_INTEGRITY, stopFor(vector("1")));
        assertEquals(0, client.sent.size());
    }

    @Test
    void unreadableDocumentStops() {
        store.findFailure = new DocumentIntegrityException("persistence_status is not COMPLETE");
        assertEquals(StopReason.DOCUMENT_INTEGRITY, stopFor(vector("1")));
        assertEquals(0, client.sent.size());
    }

    // ---- insert race

    @Test
    void refusedInsertIsReadBackAndAcceptedOnlyIfIdentical() {
        ScoredTransaction d = persisted("1");
        store.docs.clear();
        store.racer = d;
        assertEquals(Outcome.PERSISTED, process(vector("1")));

        store.docs.clear();
        store.racer = d;
        client.queued.add(Fakes.Client.scored("1", 0.30));
        assertEquals(StopReason.RECORD_CONFLICT, stopFor(vector("1")));
        assertEquals(d, store.docs.get("1"), "not overwritten");
    }

    // ---- failure matrix

    @Test
    void unsafeRecordAcceptedByPythonStops() {
        // schema.py only requires computed_at_utc to be a non-empty string
        byte[] badStamp = bytes(json("1").replace(STAMP, "yesterday"));
        client.queued.add(Fakes.Client.scored("1", 0.25));
        assertEquals(StopReason.UNSAFE_RECORD_ACCEPTED, stopFor(badStamp));
        assertEquals(0, store.docs.size());
    }

    @Test
    void versionMismatchUnavailableAndViolationStop() {
        client.queued.add(new ScoreResult.VersionMismatch("x"));
        assertEquals(StopReason.VERSION_MISMATCH, stopFor(vector("1")));
        client.queued.add(new ScoreResult.Unavailable("x"));
        assertEquals(StopReason.SCORING_UNAVAILABLE, stopFor(vector("1")));
        client.queued.add(new ScoreResult.Violation("x"));
        assertEquals(StopReason.SCORING_CONTRACT, stopFor(vector("1")));
        assertEquals(0, store.docs.size());
    }

    @Test
    void responseForAnotherTransactionOrModelStops() {
        client.queued.add(Fakes.Client.scored("2", 0.25));
        assertEquals(StopReason.RESPONSE_ID_MISMATCH, stopFor(vector("1")));
        client.queued.add(new ScoreResult.Scored("1", 0.25, "fit-1", "OTHER", "1.8",
                "freq-c1.8-a1-dd3be4cac0ce", "1.0.0"));
        assertEquals(StopReason.PIN_MISMATCH, stopFor(vector("1")));
        assertEquals(0, store.docs.size());
    }

    @Test
    void mongoFailuresStop() {
        store.findFailure = new IllegalStateException("down");
        assertEquals(StopReason.STORE_UNAVAILABLE, stopFor(vector("1")));
        store.findFailure = null;
        store.insertFailure = new IllegalStateException("down");
        assertEquals(StopReason.STORE_UNAVAILABLE, stopFor(vector("1")));
    }

    @Test
    void nullValueIsForwardedAsAnEmptyBody() {
        client.queued.add(new ScoreResult.Invalid("empty"));
        assertEquals(Outcome.SKIPPED_422, process(null));
        assertEquals(0, client.sent.get(0).length);
    }

    // ---- 422 breaker

    private Outcome invalid() {
        client.queued.add(new ScoreResult.Invalid("bad"));
        Outcome o = process(bytes("{}"));
        orchestrator.committed(o);
        return o;
    }

    @Test
    void tenthConsecutive422StopsUncommitted() {
        for (int i = 0; i < 9; i++) assertEquals(Outcome.SKIPPED_422, invalid());
        client.queued.add(new ScoreResult.Invalid("bad"));
        assertEquals(StopReason.INVALID_BREAKER, stopFor(bytes("{}")));
        assertEquals(9, counters.committed);
        assertEquals(9, counters.skipped422);
    }

    @Test
    void persistedAndFastPathCommitsResetTheCounter() {
        for (int i = 0; i < 9; i++) invalid();
        orchestrator.committed(process(vector("1")));
        for (int i = 0; i < 9; i++) invalid();
        orchestrator.committed(process(vector("1"))); // fast path
        for (int i = 0; i < 9; i++) invalid();
        assertEquals(27, counters.skipped422);
    }

    private static ScoredTransaction with(ScoredTransaction d, byte[] raw, double p, ModelPins pins) {
        return new ScoredTransaction(d.transactionId(), d.transactionDt(), d.computedAtUtc(), d.schemaVersion(),
                d.featureContractVersion(), d.frequencyTableVersion(), d.features(), raw, d.rawSha256(),
                d.coreSha256(), p, pins, d.decision(), d.source(), d.firstPersistedAt());
    }
}
