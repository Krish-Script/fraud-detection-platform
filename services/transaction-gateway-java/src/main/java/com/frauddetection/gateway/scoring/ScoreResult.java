package com.frauddetection.gateway.scoring;

/** Outcome of one POST /v1/score, after retries. */
public sealed interface ScoreResult {

    /** A well-formed 200. */
    record Scored(String transactionId, double fraudProbability, String modelId, String modelSha256,
                  String featureContractVersion, String frequencyTableVersion,
                  String scoringSchemaVersion) implements ScoreResult {

        public boolean matches(ModelPins p) {
            return modelId.equals(p.modelId()) && modelSha256.equals(p.modelSha256())
                    && featureContractVersion.equals(p.featureContractVersion())
                    && frequencyTableVersion.equals(p.frequencyTableVersion())
                    && scoringSchemaVersion.equals(p.scoringSchemaVersion());
        }
    }

    /** 422 invalid_request. */
    record Invalid(String detail) implements ScoreResult {}

    /** 409 version_mismatch. */
    record VersionMismatch(String detail) implements ScoreResult {}

    /** 5xx, timeout or connection error after all retries. */
    record Unavailable(String detail) implements ScoreResult {}

    /** Any other status, or a body that does not match the contract. Never retried, never skipped. */
    record Violation(String detail) implements ScoreResult {}
}
