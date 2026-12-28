package com.frauddetection.gateway.replay;

import static com.frauddetection.gateway.replay.TestData.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.frauddetection.gateway.kafka.producer.TransactionEventFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.List;
import java.util.function.LongSupplier;
import org.junit.jupiter.api.Test;

class ReplayPacingServiceTest {
    private static final Instant BASE = Instant.parse("2026-01-01T00:00:00Z");

    /** Wall clock derived from the same fake monotonic time that the pacer sleeps on. */
    private static Clock clockOn(LongSupplier nanos) {
        return new Clock() {
            @Override public ZoneId getZone() { return ZoneOffset.UTC; }
            @Override public Clock withZone(ZoneId zone) { return this; }
            @Override public Instant instant() { return BASE.plusNanos(nanos.getAsLong()); }
        };
    }

    private static ReplayService service(double rate, ReplayServiceTest.FakeBroker b, Clock clock,
                                         LongSupplier nanoTime, ReplayPacer.Sleeper sleeper) throws Exception {
        Path dir = Files.createTempDirectory("replay-pacing");
        Path tx = TestData.write(dir, "tx.csv", TX_HEADER,
                List.of(ok("30", "300000"), ok("20", "200000"), ok("10", "200000"), ok("40", "86400")));
        Path id = TestData.write(dir, "id.csv", ID_HEADER, List.of());
        var props = new ReplayProperties(true, false, tx.toString(), id.toString(), 86_400, 7_306_520, null,
                "transaction.events", 5, 5, 3, rate);
        var factory = new TransactionEventFactory(clock, () -> "c1a9e2f0-1234-4abc-8def-0123456789ab");
        return new ReplayService(props, b, b, factory, nanoTime, sleeper);
    }

    @Test void waitsBeforeStampingThePublishTime() throws Exception {
        var t = new ReplayPacerTest.FakeTime(0);
        var b = new ReplayServiceTest.FakeBroker();
        service(4, b, clockOn(t::nanoTime), t::nanoTime, t::sleep).run();

        var mapper = new ObjectMapper();
        for (int i = 0; i < 4; i++) {
            assertEquals(BASE.plusMillis(250L * i),
                    Instant.parse(mapper.readTree(b.values.get(i)).get("event_published_at_utc").textValue()));
        }
    }

    @Test void pacingChangesNeitherOrderNorPayload() throws Exception {
        var unpaced = new ReplayServiceTest.FakeBroker();
        service(0, unpaced, Clock.fixed(BASE, ZoneOffset.UTC),
                () -> { throw new AssertionError("clock read"); },
                n -> { throw new AssertionError("slept"); }).run();

        var t = new ReplayPacerTest.FakeTime(0);
        var paced = new ReplayServiceTest.FakeBroker();
        service(4, paced, Clock.fixed(BASE, ZoneOffset.UTC), t::nanoTime, t::sleep).run();

        assertEquals(unpaced.keys, paced.keys);
        assertEquals(unpaced.values, paced.values);
        assertEquals(3, t.sleeps.size());
    }

    @Test void invalidRatePublishesNothing() throws Exception {
        for (double bad : new double[] {-1, -1e-9, Double.NaN, Double.POSITIVE_INFINITY, Double.NEGATIVE_INFINITY}) {
            var b = new ReplayServiceTest.FakeBroker();
            var s = service(bad, b, Clock.fixed(BASE, ZoneOffset.UTC), () -> 0L, n -> {});
            var e = assertThrows(ReplayException.class, s::run, "rate " + bad);
            assertTrue(e.getMessage().contains("rate-per-second"), e.getMessage());
            assertEquals(0, b.sendCalls.get());
        }
    }
}
