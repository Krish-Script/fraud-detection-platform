package com.frauddetection.gateway.replay;

import java.util.function.LongSupplier;
import org.slf4j.Logger;

/**
 * Open-loop pacing on a monotonic clock. Record {@code i} is due at {@code t0 + i * 1e9 / rate} ns, where
 * {@code t0} is taken at the first call. The schedule is never re-anchored: after a stall, overdue records are
 * released without waiting until the replay has caught up. A rate of 0 disables pacing entirely.
 * One instance per publish run; not thread-safe.
 */
final class ReplayPacer {
    @FunctionalInterface
    interface Sleeper {
        void sleep(long nanos) throws InterruptedException;
    }

    private final double ratePerSecond;
    private final LongSupplier nanoTime;
    private final Sleeper sleeper;

    private long t0;
    private long released;
    private long lastElapsedNanos;
    private long maxLatenessNanos;
    private long maxLatenessIndex;

    ReplayPacer(double ratePerSecond, LongSupplier nanoTime, Sleeper sleeper) {
        this.ratePerSecond = ratePerSecond;
        this.nanoTime = nanoTime;
        this.sleeper = sleeper;
    }

    /** Blocks until record {@code index} (0-based, called in order) is due. */
    void awaitDue(long index) {
        if (ratePerSecond == 0) return;
        if (released == 0) t0 = nanoTime.getAsLong();
        long due = (long) (index * 1e9 / ratePerSecond);
        long elapsed = nanoTime.getAsLong() - t0;
        while (elapsed < due) {   // a sleeper may return early
            try {
                sleeper.sleep(due - elapsed);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new ReplayException("Interrupted while pacing before record " + index
                        + ". The topic may hold a partial log: delete and recreate it.", e);
            }
            elapsed = nanoTime.getAsLong() - t0;
        }
        released++;
        lastElapsedNanos = elapsed;
        if (elapsed - due > maxLatenessNanos) {
            maxLatenessNanos = elapsed - due;
            maxLatenessIndex = index;
        }
    }

    /** Releases per second between the first and the last release; NaN with fewer than two. */
    double achievedRatePerSecond() {
        return released < 2 || lastElapsedNanos == 0 ? Double.NaN : (released - 1) * 1e9 / lastElapsedNanos;
    }

    long maxLatenessNanos() {
        return maxLatenessNanos;
    }

    long maxLatenessIndex() {
        return maxLatenessIndex;
    }

    void logSummary(Logger log) {
        if (ratePerSecond == 0) return;
        log.info("Pacing: target_rate={} achieved_rate={} released={} max_lateness_ms={} at_index={}",
                ratePerSecond, achievedRatePerSecond(), released, maxLatenessNanos / 1e6, maxLatenessIndex);
    }
}
