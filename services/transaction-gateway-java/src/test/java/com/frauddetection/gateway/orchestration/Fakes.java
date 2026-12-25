package com.frauddetection.gateway.orchestration;

import com.frauddetection.gateway.persistence.mongo.PredictionStore;
import com.frauddetection.gateway.persistence.mongo.ScoredTransaction;
import com.frauddetection.gateway.scoring.ModelPins;
import com.frauddetection.gateway.scoring.ScoreResult;
import com.frauddetection.gateway.scoring.ScoringClient;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

public final class Fakes {
    private Fakes() {}

    public static final ModelPins PINS = new ModelPins("fit-1", "modelsha", "1.8",
            "freq-c1.8-a1-dd3be4cac0ce", "tablesha", "1.0.0");
    public static final Clock CLOCK = Clock.fixed(Instant.parse("2026-12-24T00:00:00Z"), ZoneOffset.UTC);

    public static final class Store implements PredictionStore {
        public final Map<String, ScoredTransaction> docs = new HashMap<>();
        public RuntimeException findFailure;
        public RuntimeException insertFailure;
        /** Simulates a document that appears between find() and insertIfAbsent(). */
        public ScoredTransaction racer;
        public int inserts;

        @Override
        public Optional<ScoredTransaction> find(String id) {
            if (findFailure != null) throw findFailure;
            return Optional.ofNullable(docs.get(id));
        }

        @Override
        public boolean insertIfAbsent(ScoredTransaction tx) {
            if (insertFailure != null) throw insertFailure;
            if (racer != null) {
                docs.put(racer.transactionId(), racer);
                racer = null;
            }
            if (docs.containsKey(tx.transactionId())) return false;
            docs.put(tx.transactionId(), tx);
            inserts++;
            return true;
        }
    }

    public static final class Client implements ScoringClient {
        public final List<byte[]> sent = new ArrayList<>();
        public final Deque<ScoreResult> queued = new ArrayDeque<>();

        @Override
        public ModelPins health() {
            return PINS;
        }

        /** With nothing queued, behaves like a healthy service for a safe vector. */
        @Override
        public ScoreResult score(byte[] raw) {
            sent.add(raw.clone());
            if (!queued.isEmpty()) return queued.poll();
            RawVector v = RawVector.inspect(raw);
            return scored(v.transactionId(), 0.25);
        }

        public static ScoreResult.Scored scored(String id, double probability) {
            return new ScoreResult.Scored(id, probability, PINS.modelId(), PINS.modelSha256(),
                    PINS.featureContractVersion(), PINS.frequencyTableVersion(), PINS.scoringSchemaVersion());
        }
    }

    public static ScoringOrchestrator orchestrator(Store store, Client client, ScoringCounters counters) {
        return new ScoringOrchestrator(store, client, PINS, new DecisionRule("placeholder-threshold-v0", 0.5),
                10, CLOCK, counters);
    }
}
