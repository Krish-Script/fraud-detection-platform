package com.frauddetection.gateway.scoring;

/** Scoring provenance. {@code frequencyTableSha256} is only reported by GET /health. */
public record ModelPins(String modelId, String modelSha256, String featureContractVersion,
                        String frequencyTableVersion, String frequencyTableSha256,
                        String scoringSchemaVersion) {

    public boolean complete() {
        return notBlank(modelId) && notBlank(modelSha256) && notBlank(featureContractVersion)
                && notBlank(frequencyTableVersion) && notBlank(frequencyTableSha256)
                && notBlank(scoringSchemaVersion);
    }

    private static boolean notBlank(String s) {
        return s != null && !s.isBlank();
    }
}
