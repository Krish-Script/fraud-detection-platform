package com.frauddetection.gateway.kafka.consumer;

import static com.frauddetection.gateway.orchestration.Vectors.vector;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.frauddetection.gateway.orchestration.Fakes;
import com.frauddetection.gateway.orchestration.ScoringCounters;
import com.frauddetection.gateway.scoring.ScoreResult;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;

class ScoringLoopTest {

    /** A one-partition log with a committed offset, like Kafka with max.poll.records=1. */
    private static final class Log implements RecordSource {
        final List<byte[]> values = new ArrayList<>();
        final List<Long> commits = new ArrayList<>();
        final AtomicBoolean stop = new AtomicBoolean();
        long committed;
        boolean failNextCommit;
        private long position = -1;

        @Override
        public List<FeatureRecord> poll() {
            if (position < 0) position = committed;
            if (position >= values.size()) {
                stop.set(true); // test convenience: end of log ends the run
                return List.of();
            }
            long at = position++;
            return List.of(new FeatureRecord("t", 0, at, values.get((int) at)));
        }

        @Override
        public void commit(FeatureRecord r) {
            if (failNextCommit) {
                failNextCommit = false;
                throw new IllegalStateException("commit failed");
            }
            committed = r.offset() + 1;
            commits.add(committed);
        }

        @Override
        public void wakeup() {}

        @Override
        public void close() {}

        int run(Fakes.Store store, Fakes.Client client, ScoringCounters counters, long stopAfter) {
            position = -1;
            stop.set(false);
            return new ScoringLoop(this, Fakes.orchestrator(store, client, counters), counters, stopAfter, stop).run();
        }
    }

    private final Log log = new Log();
    private final Fakes.Store store = new Fakes.Store();
    private final Fakes.Client client = new Fakes.Client();

    @Test
    void commitsEachOffsetInOrder() {
        log.values.addAll(List.of(vector("1"), vector("2"), vector("3")));
        assertEquals(0, log.run(store, client, new ScoringCounters(), 0));
        assertEquals(List.of(1L, 2L, 3L), log.commits);
    }

    @Test
    void stopAfterCountsCommittedRecords() {
        log.values.addAll(List.of(vector("1"), vector("2"), vector("3")));
        assertEquals(0, log.run(store, client, new ScoringCounters(), 2));
        assertEquals(2, log.committed);
        assertEquals(2, client.sent.size());
    }

    @Test
    void persistThenCommitFailureRedeliversWithoutRescoring() {
        log.values.add(vector("1"));
        log.failNextCommit = true;
        assertEquals(8, log.run(store, client, new ScoringCounters(), 0));
        assertEquals(0, log.committed);
        assertEquals(1, store.docs.size());

        client.sent.clear();
        ScoringCounters second = new ScoringCounters();
        assertEquals(0, log.run(store, client, second, 0));
        assertEquals(0, client.sent.size());
        assertEquals(1, second.fastPath);
        assertEquals(1, log.committed);
        assertEquals(1, store.inserts);
    }

    @Test
    void aStopNeverCommitsTheFailingOrAnyLaterOffset() {
        log.values.addAll(List.of(vector("1"), vector("2"), vector("3")));
        client.queued.add(Fakes.Client.scored("1", 0.1));
        client.queued.add(new ScoreResult.VersionMismatch("x"));
        assertEquals(2, log.run(store, client, new ScoringCounters(), 0));
        assertEquals(List.of(1L), log.commits);
        assertEquals(2, client.sent.size(), "offset 2 was never touched");
    }

    @Test
    void restartAfterTheBreakerStartsCountingAgain() {
        for (int i = 0; i < 25; i++) log.values.add(vector("x"));
        for (int i = 0; i < 25; i++) client.queued.add(new ScoreResult.Invalid("bad"));
        assertEquals(4, log.run(store, client, new ScoringCounters(), 0));
        assertEquals(9, log.committed);
        // a restart skips the record that tripped the breaker: restarting IS the operator's authorisation
        assertEquals(4, log.run(store, client, new ScoringCounters(), 0));
        assertEquals(18, log.committed);
    }
}
