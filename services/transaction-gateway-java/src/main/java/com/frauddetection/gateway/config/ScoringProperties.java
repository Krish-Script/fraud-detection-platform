package com.frauddetection.gateway.config;

import com.frauddetection.gateway.scoring.ModelPins;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import org.springframework.boot.context.properties.ConfigurationProperties;

/** Bound from {@code scoring.*}. Topic, group, Mongo URI and database deliberately have no default. */
@ConfigurationProperties(prefix = "scoring")
public record ScoringProperties(
        boolean enabled,
        String topic,
        String groupId,
        URI baseUrl,
        long stopAfterRecords,
        int maxConsecutive422,
        Duration connectTimeout,
        Duration requestTimeout,
        List<Duration> retryBackoff,
        Mongo mongo,
        Decision decision,
        Expected expected) {

    public record Mongo(String uri, String database) {
        @Override
        public String toString() {
            return "Mongo[uri=<redacted>, database=" + database + "]";
        }
    }

    public record Decision(String ruleId, double threshold) {}

    /** The model this consumer is allowed to persist predictions from. */
    public record Expected(String modelId, String modelSha256, String featureContractVersion,
                           String frequencyTableVersion, String frequencyTableSha256,
                           String scoringSchemaVersion) {
        public ModelPins toPins() {
            return new ModelPins(modelId, modelSha256, featureContractVersion, frequencyTableVersion,
                    frequencyTableSha256, scoringSchemaVersion);
        }
    }

    public void validate() {
        require(notBlank(topic), "scoring.topic is not set");
        require(notBlank(groupId), "scoring.group-id is not set");
        require(baseUrl != null, "scoring.base-url is not set");
        require(mongo != null && notBlank(mongo.uri()), "scoring.mongo.uri is not set (env SCORING_MONGO_URI)");
        require(notBlank(mongo.database()), "scoring.mongo.database is not set");
        require(stopAfterRecords >= 0, "scoring.stop-after-records must be >= 0");
        require(maxConsecutive422 >= 1, "scoring.max-consecutive-422 must be >= 1");
        require(connectTimeout != null && requestTimeout != null && retryBackoff != null, "scoring timeouts are not set");
        require(decision != null, "scoring.decision is not set");
        require(expected != null && expected.toPins().complete(), "scoring.expected.* is incomplete");
    }

    private static boolean notBlank(String s) {
        return s != null && !s.isBlank();
    }

    private static void require(boolean ok, String message) {
        if (!ok) throw new IllegalStateException(message);
    }
}
