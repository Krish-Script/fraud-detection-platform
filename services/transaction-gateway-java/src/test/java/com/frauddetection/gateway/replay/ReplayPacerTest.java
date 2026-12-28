package com.frauddetection.gateway.replay;

import static org.junit.jupiter.api.Assertions.*;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;

class ReplayPacerTest {
    private static final long MS = 1_000_000L;

    /** Deterministic time: only the sleeper and the test move it. */
    static final class FakeTime {
        long now;
        final List<Long> sleeps = new ArrayList<>();

        FakeTime(long start) { now = start; }
        long nanoTime() { return now; }
        void sleep(long nanos) { sleeps.add(nanos); now += nanos; }
    }

    private static ReplayPacer pacer(double rate, FakeTime t) {
        return new ReplayPacer(rate, t::nanoTime, t::sleep);
    }

    @Test void zeroRateNeverReadsTheClockOrSleeps() {
        var p = new ReplayPacer(0, () -> { throw new AssertionError("clock read"); },
                n -> { throw new AssertionError("slept"); });
        for (int i = 0; i < 3; i++) p.awaitDue(i);
    }

    @Test void releasesOnTheScheduleAnchoredAtTheFirstCall() {
        var t = new FakeTime(5_000);
        var p = pacer(4, t);
        for (int i = 0; i < 4; i++) {
            p.awaitDue(i);
            assertEquals(5_000 + i * 250 * MS, t.now);
        }
        assertEquals(4.0, p.achievedRatePerSecond(), 1e-9);
        assertEquals(0, p.maxLatenessNanos());
    }

    @Test void afterAStallItCatchesUpAndKeepsTheOriginalSchedule() {
        var t = new FakeTime(0);
        var p = pacer(10, t);              // one record every 100 ms
        p.awaitDue(0);
        t.now += 350 * MS;                 // stall: records 1..3 are now overdue
        for (int i = 1; i <= 3; i++) p.awaitDue(i);
        assertTrue(t.sleeps.isEmpty());
        assertEquals(350 * MS, t.now);
        p.awaitDue(4);
        assertEquals(400 * MS, t.now);     // original grid, not 350 ms + 100 ms
        assertEquals(250 * MS, p.maxLatenessNanos());
        assertEquals(1, p.maxLatenessIndex());
    }

    @Test void oversleepingDoesNotAccumulate() {
        var t = new FakeTime(0);
        var p = new ReplayPacer(10, t::nanoTime, n -> t.now += n + 3 * MS);
        for (int i = 0; i < 50; i++) p.awaitDue(i);
        assertEquals(49 * 100 * MS + 3 * MS, t.now);
        assertEquals(3 * MS, p.maxLatenessNanos());
    }

    @Test void anEarlyWakeUpSleepsAgain() {
        var t = new FakeTime(0);
        var p = new ReplayPacer(10, t::nanoTime, n -> t.now += Math.max(1, n / 2));
        p.awaitDue(0);
        p.awaitDue(1);
        assertEquals(100 * MS, t.now);
    }

    @Test void nonIntegerIntervalsDoNotDrift() {
        var t = new FakeTime(0);
        var p = pacer(3, t);
        for (int i = 0; i <= 3_000; i++) p.awaitDue(i);
        assertEquals(1_000_000 * MS, t.now);
    }

    @Test void survivesNanoTimeWrappingAround() {
        var t = new FakeTime(Long.MAX_VALUE - 100 * MS);
        var p = pacer(4, t);
        p.awaitDue(0);
        p.awaitDue(1);
        assertEquals(List.of(250 * MS), t.sleeps);
    }

    @Test void interruptionAbortsAndRestoresTheFlag() {
        var p = new ReplayPacer(1, () -> 0L, n -> { throw new InterruptedException(); });
        p.awaitDue(0);
        var e = assertThrows(ReplayException.class, () -> p.awaitDue(1));
        assertTrue(e.getMessage().contains("delete and recreate"));
        assertTrue(Thread.interrupted());   // also clears it for the next test
    }
}
