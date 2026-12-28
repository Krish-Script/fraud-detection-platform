package com.frauddetection.gateway.timing;

import com.frauddetection.gateway.kafka.consumer.FeatureRecord;
import com.frauddetection.gateway.kafka.consumer.RecordSource;
import com.frauddetection.gateway.persistence.mongo.PredictionStore;
import com.frauddetection.gateway.persistence.mongo.ScoredTransaction;
import com.frauddetection.gateway.scoring.ModelPins;
import com.frauddetection.gateway.scoring.ScoreResult;
import com.frauddetection.gateway.scoring.ScoringClient;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.util.List;
import java.util.Optional;
import java.util.function.LongConsumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Opt-in per-record stage timing for the scoring consumer, as decorators around its three collaborators.
 * Disabled, {@code wrap} returns its argument. Enabled, one CSV row is written per successfully committed record.
 *
 * <p>Results and exceptions of the wrapped calls pass through unchanged, and a failure to write a row never
 * reaches the caller: it ends the recording and is reported by {@link #close()}. Assumes one record per poll
 * ({@code max.poll.records=1}) and a single consumer thread.
 */
public final class StageTiming implements AutoCloseable {
    static final String HEADER = "offset,record_timestamp_ms,record_timestamp_type,receive_epoch_ms,"
            + "lookup_ns,http_ns,persist_ns,commit_ns,total_ns,commit_return_epoch_ms,commit_elapsed_ns";
    private static final Logger log = LoggerFactory.getLogger(StageTiming.class);
    private static final long NOT_CALLED = -1;

    private final Writer out;   // null when disabled
    private final LongSupplier nanoTime;
    private final Clock clock;
    private final long openNanos;   // zero point of commit_elapsed_ns; unused when disabled

    private long rows;
    private boolean failed;

    private FeatureRecord current;
    private long receiveNanos;
    private long receiveMillis;
    private long lookupNanos;
    private long httpNanos;
    private long persistNanos;

    StageTiming(Writer out, LongSupplier nanoTime, Clock clock) {
        this.out = out;
        this.nanoTime = nanoTime;
        this.clock = clock;
        this.openNanos = out == null ? 0 : nanoTime.getAsLong();
        if (out != null) write(HEADER);
    }

    /**
     * @param path blank or null disables timing; otherwise the CSV to create
     * @throws UncheckedIOException if the file exists already or cannot be created
     */
    public static StageTiming open(String path) {
        if (path == null || path.isBlank()) return new StageTiming(null, null, null);
        try {
            Writer out = Files.newBufferedWriter(Path.of(path), StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
            log.info("stage timing enabled: {}", path);
            return new StageTiming(out, System::nanoTime, Clock.systemUTC());
        } catch (IOException e) {
            throw new UncheckedIOException("cannot create scoring.timing-file " + path + ": " + e, e);
        }
    }

    public RecordSource wrap(RecordSource delegate) {
        if (out == null) return delegate;
        return new RecordSource() {
            @Override
            public List<FeatureRecord> poll() {
                List<FeatureRecord> records = delegate.poll();
                if (!records.isEmpty()) received(records);
                return records;
            }

            @Override
            public void commit(FeatureRecord processed) {
                long start = nanoTime.getAsLong();
                delegate.commit(processed);   // if this throws, there is no row
                long end = nanoTime.getAsLong();
                // Signed long differences of nanoTime stay correct if the counter wraps.
                committed(processed, end - start, end - receiveNanos, clock.millis(), end - openNanos);
            }

            @Override
            public void wakeup() {
                delegate.wakeup();
            }

            @Override
            public void close() {
                delegate.close();
            }
        };
    }

    public ScoringClient wrap(ScoringClient delegate) {
        if (out == null) return delegate;
        return new ScoringClient() {
            @Override
            public ModelPins health() {
                return delegate.health();
            }

            @Override
            public ScoreResult score(byte[] rawValue) {
                long start = nanoTime.getAsLong();
                try {
                    return delegate.score(rawValue);
                } finally {
                    httpNanos = add(httpNanos, nanoTime.getAsLong() - start);
                }
            }
        };
    }

    public PredictionStore wrap(PredictionStore delegate) {
        if (out == null) return delegate;
        return new PredictionStore() {
            @Override
            public Optional<ScoredTransaction> find(String transactionId) {
                return timed(() -> delegate.find(transactionId), n -> lookupNanos = add(lookupNanos, n));
            }

            @Override
            public boolean insertIfAbsent(ScoredTransaction tx) {
                return timed(() -> delegate.insertIfAbsent(tx), n -> persistNanos = add(persistNanos, n));
            }
        };
    }

    private <T> T timed(Supplier<T> call, LongConsumer elapsed) {
        long start = nanoTime.getAsLong();
        try {
            return call.get();
        } finally {
            elapsed.accept(nanoTime.getAsLong() - start);
        }
    }

    private static long add(long total, long nanos) {
        return total == NOT_CALLED ? nanos : total + nanos;
    }

    private void received(List<FeatureRecord> records) {
        receiveNanos = nanoTime.getAsLong();
        receiveMillis = clock.millis();
        lookupNanos = NOT_CALLED;
        httpNanos = NOT_CALLED;
        persistNanos = NOT_CALLED;
        current = records.get(0);
        if (records.size() != 1) fail("poll returned " + records.size() + " records; timing needs exactly one", null);
    }

    private void committed(FeatureRecord record, long commitNanos, long totalNanos, long commitReturnMillis,
                           long commitElapsedNanos) {
        if (record != current || failed) return;
        current = null;
        boolean written = write(record.offset() + "," + record.timestamp() + "," + record.timestampType().name()
                + "," + receiveMillis + "," + field(lookupNanos) + "," + field(httpNanos) + ","
                + field(persistNanos) + "," + commitNanos + "," + totalNanos + "," + commitReturnMillis + "," + commitElapsedNanos);
        if (written) rows++;
    }

    private static String field(long nanos) {
        return nanos == NOT_CALLED ? "" : Long.toString(nanos);
    }

    private boolean write(String line) {
        if (failed) return false;
        try {
            out.write(line);
            out.write('\n');
            return true;
        } catch (IOException e) {
            fail("cannot write", e);
            return false;
        }
    }

    private void fail(String why, IOException cause) {
        failed = true;
        log.error("stage timing stopped, the file is incomplete: {}", why, cause);
    }

    long rowsWritten() {
        return rows;
    }

    boolean complete() {
        return !failed;
    }

    @Override
    public void close() {
        if (out == null) return;
        try {
            out.close();
        } catch (IOException e) {
            fail("cannot close", e);
        }
        log.info("stage timing: rows_written={} complete={}", rows, failed ? "no" : "yes");
    }
}
