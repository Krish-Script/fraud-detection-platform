package com.frauddetection.gateway.kafka.consumer;

import com.frauddetection.gateway.orchestration.ScoringCounters;
import com.frauddetection.gateway.orchestration.ScoringOrchestrator;
import com.frauddetection.gateway.orchestration.ScoringStopException;
import com.frauddetection.gateway.orchestration.StopReason;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Strictly sequential: process, commit that record's offset + 1, only then take the next one. Any stop leaves
 * the loop immediately, so a later offset can never be committed past an unfinished record.
 */
public final class ScoringLoop {
    private static final Logger log = LoggerFactory.getLogger(ScoringLoop.class);
    private static final long PROGRESS_EVERY = 1_000;

    private final RecordSource source;
    private final ScoringOrchestrator orchestrator;
    private final ScoringCounters counters;
    private final long stopAfterRecords;
    private final AtomicBoolean stopRequested;

    /** @param stopAfterRecords stop after this many commits; 0 = run until stopped */
    public ScoringLoop(RecordSource source, ScoringOrchestrator orchestrator, ScoringCounters counters,
                       long stopAfterRecords, AtomicBoolean stopRequested) {
        this.source = source;
        this.orchestrator = orchestrator;
        this.counters = counters;
        this.stopAfterRecords = stopAfterRecords;
        this.stopRequested = stopRequested;
    }

    /** @return the process exit code */
    public int run() {
        String stopped = "none";
        int exitCode = 0;
        try {
            while (!stopRequested.get() && !limitReached()) {
                for (FeatureRecord record : source.poll()) {
                    if (stopRequested.get() || limitReached()) break;
                    ScoringOrchestrator.Outcome outcome = orchestrator.process(record);
                    commit(record);
                    orchestrator.committed(outcome);
                    if (counters.committed % PROGRESS_EVERY == 0) log.info("progress: {}", counters);
                }
            }
        } catch (ScoringStopException e) {
            if (!stopRequested.get()) {
                stopped = e.reason().name();
                exitCode = e.reason().exitCode();
                log.error("STOP {}: {}", e.reason(), e.getMessage(), e.getCause());
            }
        } catch (RuntimeException e) {
            if (!stopRequested.get()) { // a wakeup during shutdown is expected
                stopped = StopReason.KAFKA_FAILURE.name();
                exitCode = StopReason.KAFKA_FAILURE.exitCode();
                log.error("STOP {}", StopReason.KAFKA_FAILURE, e);
            }
        } finally {
            log.info("scoring summary: {} stop_reason={} exit_code={}", counters, stopped, exitCode);
        }
        return exitCode;
    }

    private void commit(FeatureRecord record) {
        try {
            source.commit(record);
        } catch (RuntimeException e) {
            throw new ScoringStopException(StopReason.COMMIT_FAILED,
                    "offset commit failed after offset " + record.offset() + "; it will be redelivered", e);
        }
    }

    private boolean limitReached() {
        return stopAfterRecords > 0 && counters.committed >= stopAfterRecords;
    }
}
