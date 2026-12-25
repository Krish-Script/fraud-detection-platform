package com.frauddetection.gateway.persistence.mongo;

import com.mongodb.WriteConcern;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.UpdateOptions;
import com.mongodb.client.result.UpdateResult;
import java.util.Optional;
import org.bson.Document;

/** One collection, journaled writes, single atomic {@code $setOnInsert} upsert. */
public final class MongoPredictionStore implements PredictionStore {
    public static final String COLLECTION = "scored_transactions";

    private final MongoDatabase database;
    private final MongoCollection<Document> collection;

    public MongoPredictionStore(MongoDatabase database) {
        this.database = database;
        this.collection = database.getCollection(COLLECTION).withWriteConcern(WriteConcern.JOURNALED);
    }

    /** Fails fast on bad credentials or an unreachable server. */
    public void ping() {
        database.runCommand(new Document("ping", 1));
    }

    @Override
    public Optional<ScoredTransaction> find(String transactionId) {
        Document d = collection.find(Filters.eq("_id", transactionId)).first();
        return Optional.ofNullable(d).map(ScoredTransactionDocument::fromDocument);
    }

    @Override
    public boolean insertIfAbsent(ScoredTransaction tx) {
        Document doc = ScoredTransactionDocument.toDocument(tx);
        doc.remove("_id"); // taken from the filter on insert
        UpdateResult result = collection.updateOne(Filters.eq("_id", tx.transactionId()),
                new Document("$setOnInsert", doc), new UpdateOptions().upsert(true));
        return result.getUpsertedId() != null;
    }
}
