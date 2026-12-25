package com.frauddetection.gateway.persistence.mongo;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.frauddetection.gateway.scoring.ModelPins;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import org.bson.BsonBinaryReader;
import org.bson.BsonBinaryWriter;
import org.bson.Document;
import org.bson.codecs.DecoderContext;
import org.bson.codecs.DocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.io.BasicOutputBuffer;
import org.junit.jupiter.api.Test;

class ScoredTransactionDocumentTest {

    private static ScoredTransaction sample(double probability) {
        Map<String, Object> features = new LinkedHashMap<>();
        features.put("amount_zscore_vs_entity_history", -0.0);
        features.put("freq_card1", Double.MIN_VALUE);
        features.put("txn_count_1h", 0L);
        features.put("card4", null);
        return new ScoredTransaction("1", 7_519_002L, "2026-09-13T14:02:31Z", "1.0.0", "1.8", "f", features,
                new byte[] {1, 2, 3}, "raw", "core", probability,
                new ModelPins("m", "s", "1.8", "f", "t", "1.0.0"),
                new ScoredTransaction.Decision("r", 0.5, "PASS", "PLACEHOLDER_UNCALIBRATED"),
                new ScoredTransaction.Source("topic", 0, 5L), Instant.parse("2026-12-24T00:00:00.123Z"));
    }

    private static Document viaBson(Document d) {
        BasicOutputBuffer out = new BasicOutputBuffer();
        new DocumentCodec().encode(new BsonBinaryWriter(out), d, EncoderContext.builder().build());
        return new DocumentCodec().decode(new BsonBinaryReader(ByteBuffer.wrap(out.toByteArray())),
                DecoderContext.builder().build());
    }

    private static long bits(Object o) {
        return Double.doubleToRawLongBits((Double) o);
    }

    @Test
    void bsonRoundTripPreservesEveryBitAndType() {
        for (String hex : new String[] {"3f904a1d42bfe4cf", "3f75da10b41e334d", "0000000000000000",
                "8000000000000000", "0000000000000001", "3ff0000000000000"}) {
            double p = Double.longBitsToDouble(Long.parseUnsignedLong(hex, 16));
            ScoredTransaction in = sample(p);
            ScoredTransaction out = ScoredTransactionDocument.fromDocument(
                    viaBson(ScoredTransactionDocument.toDocument(in)));
            assertEquals(Double.doubleToRawLongBits(p), Double.doubleToRawLongBits(out.fraudProbability()), hex);
            assertEquals(bits(-0.0), bits(out.features().get("amount_zscore_vs_entity_history")));
            assertEquals(in.features(), out.features());
            assertArrayEquals(in.rawVector(), out.rawVector());
            assertEquals(in.firstPersistedAt(), out.firstPersistedAt());
            assertEquals(in.decision(), out.decision());
            assertEquals(in.scoring(), out.scoring());
            assertEquals(in.source(), out.source());
        }
    }

    @Test
    void noLabelFieldIsWritten() {
        Document d = ScoredTransactionDocument.toDocument(sample(0.1));
        assertFalse(d.toJson().toLowerCase().contains("isfraud"));
    }

    @Test
    void incompleteOrWronglyTypedDocumentsAreRejected() {
        for (String key : new String[] {"doc_schema_version", "persistence_status", "transaction_id",
                "transaction_dt", "computed_at_utc", "features", "raw_vector", "raw_sha256", "core_sha256",
                "fraud_probability", "scoring", "decision", "source", "first_persisted_at"}) {
            Document d = viaBson(ScoredTransactionDocument.toDocument(sample(0.1)));
            d.remove(key);
            assertThrows(DocumentIntegrityException.class, () -> ScoredTransactionDocument.fromDocument(d), key);
        }
        Document pending = ScoredTransactionDocument.toDocument(sample(0.1)).append("persistence_status", "PENDING");
        assertThrows(DocumentIntegrityException.class, () -> ScoredTransactionDocument.fromDocument(pending));
        Document wrong = ScoredTransactionDocument.toDocument(sample(0.1)).append("transaction_dt", 1);
        assertThrows(DocumentIntegrityException.class, () -> ScoredTransactionDocument.fromDocument(wrong));
    }
}
