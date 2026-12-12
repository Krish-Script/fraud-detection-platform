package com.frauddetection.gateway.kafka.producer;

/** Read-only view of the target topic, used for pre- and post-publish checks. */
public interface TopicInspector {
    /**
     * @param retentionMs effective retention.ms as text, e.g. "-1"
     * @param retentionBytes effective retention.bytes as text
     * @param endOffset latest offset of partition 0 (== record count for a log that starts at 0)
     */
    record TopicState(int partitionCount, String retentionMs, String retentionBytes, long endOffset) {}

    /** Throws {@code ReplayException}-style runtime failures (topic missing, broker unreachable). */
    TopicState inspect(String topic);
}
