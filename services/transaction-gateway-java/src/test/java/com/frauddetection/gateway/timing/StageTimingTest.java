package com.frauddetection.gateway.timing;

import static com.frauddetection.gateway.orchestration.Vectors.vector;
import static org.junit.jupiter.api.Assertions.*;

import com.frauddetection.gateway.kafka.consumer.FeatureRecord;
import com.frauddetection.gateway.kafka.consumer.RecordSource;
import com.frauddetection.gateway.kafka.consumer.ScoringLoop;
import com.frauddetection.gateway.orchestration.DecisionRule;
import com.frauddetection.gateway.orchestration.Fakes;
import com.frauddetection.gateway.orchestration.ScoringCounters;
import com.frauddetection.gateway.orchestration.ScoringOrchestrator;
import com.frauddetection.gateway.persistence.mongo.PredictionStore;
import com.frauddetection.gateway.persistence.mongo.ScoredTransaction;
import com.frauddetection.gateway.scoring.ModelPins;
import com.frauddetection.gateway.scoring.ScoreResult;
import com.frauddetection.gateway.scoring.ScoringClient;
import java.io.IOException;
import java.io.StringWriter;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.common.record.TimestampType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class StageTimingTest {
    private static final long MS = 1_000_000L;
    private static final long EPOCH = 1_000_000L;

    /** Each fake call costs a fixed time: lookup 2, http 30, persist 5, commit 1 (ms). */
    private final long[] now = {0};
    private final Clock clock = new Clock() {
        @Override public ZoneId getZone() { return ZoneOffset.UTC; }
        @Override public Clock withZone(ZoneId zone) { return this; }
        @Override public Instant instant() { return Instant.ofEpochMilli(EPOCH + now[0] / MS); }
    };

    private final Fakes.Store store = new Fakes.Store();
    private final Fakes.Client client = new Fakes.Client();
    private final List<byte[]> values = new ArrayList<>();
    private final List<Long> commits = new ArrayList<>();
    private long committed;
    private RuntimeException commitFailure;
    private long pollWait;   // time spent inside poll() before a record is handed over

    private final RecordSource source = new RecordSource() {
        public List<FeatureRecord> poll() {
            if (committed >= values.size()) return List.of();
            int at = (int) committed;
            now[0] += pollWait;
            return List.of(new FeatureRecord("t", 0, at, values.get(at), 500 + at, TimestampType.CREATE_TIME));
        }
        public void commit(FeatureRecord r) {
            now[0] += MS;
            if (commitFailure != null) throw commitFailure;
            committed = r.offset() + 1;
            commits.add(committed);
        }
        public void wakeup() {}
        public void close() {}
    };

    private final PredictionStore slowStore = new PredictionStore() {
        public Optional<ScoredTransaction> find(String id) { now[0] += 2 * MS; return store.find(id); }
        public boolean insertIfAbsent(ScoredTransaction tx) { now[0] += 5 * MS; return store.insertIfAbsent(tx); }
    };

    private final ScoringClient slowClient = new ScoringClient() {
        public ModelPins health() { return client.health(); }
        public ScoreResult score(byte[] raw) { now[0] += 30 * MS; return client.score(raw); }
    };

    private int run(StageTiming timing) {
        var counters = new ScoringCounters();
        var orchestrator = new ScoringOrchestrator(timing.wrap(slowStore), timing.wrap(slowClient), Fakes.PINS,
                new DecisionRule("placeholder-threshold-v0", 0.5), 10, Fakes.CLOCK, counters);
        return new ScoringLoop(timing.wrap(source), orchestrator, counters, values.size(), new AtomicBoolean()).run();
    }

    private StageTiming enabled(Writer out) {
        return new StageTiming(out, () -> now[0], clock);
    }

    @Test void disabledByDefaultReturnsTheCollaboratorsThemselves() {
        for (String path : new String[] {null, "", "  "}) {
            try (var timing = StageTiming.open(path)) {
                assertSame(source, timing.wrap(source));
                assertSame(slowStore, timing.wrap(slowStore));
                assertSame(slowClient, timing.wrap(slowClient));
            }
        }
    }

    @Test void writesExactStageTimesAndTheRecordsOwnTimestamp() {
        values.add(vector("1"));
        var out = new StringWriter();
        var timing = enabled(out);
        assertEquals(0, run(timing));

        assertEquals(StageTiming.HEADER + "\n"
                + "0,500,CREATE_TIME,1000000," + 2 * MS + "," + 30 * MS + "," + 5 * MS + "," + MS + ","
                + 38 * MS + ",1000038," + 38 * MS + "\n", out.toString());
        assertEquals(1, timing.rowsWritten());
        assertTrue(timing.complete());
    }

    @Test void commitElapsedCountsFromOpeningAndIncludesTimeInsidePoll() {
        values.add(vector("1"));
        values.add(vector("2"));
        values.add(vector("3"));
        now[0] = 700 * MS;                       // the clock's origin is arbitrary
        var out = new StringWriter();
        var timing = enabled(out);               // opened at 700 ms
        now[0] += 50 * MS;                       // startup before the first poll
        pollWait = 100 * MS;
        assertEquals(0, run(timing));

        String[] lines = out.toString().split("\n");
        for (int i = 1; i <= 3; i++) {
            assertEquals(38 * MS, column(lines[i], "total_ns"), "poll wait is not part of total_ns");
            assertEquals(50 * MS + i * 138 * MS, column(lines[i], "commit_elapsed_ns"));
        }
    }

    @Test void commitElapsedSurvivesNanoTimeWrappingAround() {
        values.add(vector("1"));
        values.add(vector("2"));
        now[0] = Long.MAX_VALUE - 40 * MS;       // wraps during the second record
        var out = new StringWriter();
        assertEquals(0, run(enabled(out)));
        assertTrue(now[0] < 0, "the fake clock did wrap");

        String[] lines = out.toString().split("\n");
        assertEquals(38 * MS, column(lines[1], "commit_elapsed_ns"));
        assertEquals(76 * MS, column(lines[2], "commit_elapsed_ns"));
        assertEquals(38 * MS, column(lines[2], "total_ns"));
    }

    private static long column(String line, String name) {
        int at = List.of(StageTiming.HEADER.split(",")).indexOf(name);
        return Long.parseLong(line.split(",", -1)[at]);
    }

    @Test void stagesThatWereNotCalledAreEmptyAndDoNotCarryOver() {
        values.add(vector("1"));
        values.add(vector("1"));                               // fast path: lookup only
        values.add(vector("2"));
        client.queued.add(Fakes.Client.scored("1", 0.25));
        client.queued.add(new ScoreResult.Invalid("bad"));     // 422 skip: no persist
        var out = new StringWriter();
        assertEquals(0, run(enabled(out)));

        String[] lines = out.toString().split("\n");
        assertEquals(4, lines.length);
        assertArrayEquals(new String[] {"" + 2 * MS, "", ""}, stages(lines[2]));
        assertArrayEquals(new String[] {"" + 2 * MS, "" + 30 * MS, ""}, stages(lines[3]));
    }

    private static String[] stages(String line) {
        String[] f = line.split(",", -1);
        return new String[] {f[4], f[5], f[6]};
    }

    @Test void timingDoesNotChangeWhatIsScoredStoredOrCommitted() {
        values.add(vector("1"));
        values.add(vector("2"));
        assertEquals(0, run(StageTiming.open("")));
        var plainDocs = new ArrayList<>(store.docs.values().stream()
                .map(d -> d.transactionId() + d.fraudProbability() + d.decision() + d.source()).sorted().toList());
        var plainCommits = List.copyOf(commits);
        int plainCalls = client.sent.size();

        store.docs.clear();
        client.sent.clear();
        commits.clear();
        committed = 0;
        assertEquals(0, run(enabled(new StringWriter())));

        assertEquals(plainDocs, store.docs.values().stream()
                .map(d -> d.transactionId() + d.fraudProbability() + d.decision() + d.source()).sorted().toList());
        assertEquals(plainCommits, commits);
        assertEquals(plainCalls, client.sent.size());
    }

    @Test void aFailedCommitStopsAsBeforeAndWritesNoRow() {
        values.add(vector("1"));
        commitFailure = new IllegalStateException("broker gone");
        var out = new StringWriter();
        assertEquals(8, run(enabled(out)));
        assertEquals(StageTiming.HEADER + "\n", out.toString());
    }

    @Test void aStoreFailureKeepsItsStopReason() {
        values.add(vector("1"));
        store.findFailure = new IllegalStateException("mongo down");
        assertEquals(7, run(enabled(new StringWriter())));
        assertTrue(commits.isEmpty());
    }

    @Test void aWriteFailureNeverReachesTheScorer() {
        values.add(vector("1"));
        values.add(vector("2"));
        var broken = new Writer() {
            private int writes;   // the header and its newline succeed, the first row does not
            public void write(char[] c, int off, int len) throws IOException {
                if (++writes > 2) throw new IOException("disk full");
            }
            public void flush() {}
            public void close() {}
        };
        var timing = enabled(broken);
        assertEquals(0, run(timing));
        assertEquals(List.of(1L, 2L), commits);
        assertFalse(timing.complete());
        assertEquals(0, timing.rowsWritten());
    }

    @Test void openCreatesANewFileAndRefusesAnExistingOne(@TempDir Path dir) throws Exception {
        Path file = dir.resolve("timing.csv");
        StageTiming.open(file.toString()).close();
        assertEquals(StageTiming.HEADER + "\n", Files.readString(file));
        assertThrows(UncheckedIOException.class, () -> StageTiming.open(file.toString()));
        assertEquals(StageTiming.HEADER + "\n", Files.readString(file));
    }
}
