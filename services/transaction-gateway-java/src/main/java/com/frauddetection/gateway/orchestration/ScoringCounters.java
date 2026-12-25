package com.frauddetection.gateway.orchestration;

/** Process-lifetime counters, touched only by the consumer thread. */
public final class ScoringCounters {
    public long consumed;
    public long scored;
    public long inserted;
    public long fastPath;
    public long skipped422;
    public long retries;
    public long committed;

    @Override
    public String toString() {
        return "consumed=" + consumed + " scored=" + scored + " inserted=" + inserted + " fast_path=" + fastPath
                + " skipped_422=" + skipped422 + " retries=" + retries + " committed=" + committed;
    }
}
