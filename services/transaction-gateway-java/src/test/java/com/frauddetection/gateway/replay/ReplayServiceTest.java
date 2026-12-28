package com.frauddetection.gateway.replay;

import static com.frauddetection.gateway.replay.TestData.*;
import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.frauddetection.gateway.kafka.producer.EventSender;
import com.frauddetection.gateway.kafka.producer.TopicInspector;
import com.frauddetection.gateway.kafka.producer.TopicInspector.TopicState;
import com.frauddetection.gateway.kafka.producer.TransactionEventFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

class ReplayServiceTest {
    private static final ObjectMapper M = new ObjectMapper();

    static final class FakeBroker implements EventSender, TopicInspector {
        final List<String> keys = new ArrayList<>();
        final List<String> values = new ArrayList<>();
        int partitions = 1;
        String retentionMs = "-1", retentionBytes = "-1";
        long initialEnd = 0;
        int offsetGapAtSend = -1;     // ack for this send claims offset+1 (simulates a gap/reorder)
        int failAtSend = -1;          // 0-based index of the send that fails
        boolean badConfig = false;
        int flushes = 0;
        final AtomicInteger sendCalls = new AtomicInteger();

        public void verifyConfiguration() { if (badConfig) throw new IllegalStateException("idempotence off"); }
        public CompletableFuture<SendAck> send(String topic, String key, String json) {
            int i = sendCalls.getAndIncrement();
            if (i == failAtSend) return CompletableFuture.failedFuture(new RuntimeException("broker said no"));
            keys.add(key); values.add(json);
            return CompletableFuture.completedFuture(new SendAck(0, initialEnd + keys.size() - 1 + (i == offsetGapAtSend ? 1 : 0)));
        }
        public void flush() { flushes++; }
        public TopicState inspect(String topic) {
            return new TopicState(partitions, retentionMs, retentionBytes, initialEnd + keys.size());
        }
    }

    private static ReplayService service(Path dir, FakeBroker b, boolean dryRun, Long expected, List<String> txLines, List<String> idLines) throws Exception {
        Path tx = TestData.write(dir, "tx.csv", TX_HEADER, txLines);
        Path id = TestData.write(dir, "id.csv", ID_HEADER, idLines);
        var props = new ReplayProperties(true, dryRun, tx.toString(), id.toString(), 86_400, 7_306_520, expected,
                "transaction.events", 5, 5, 3, 0);
        var factory = new TransactionEventFactory(Clock.fixed(Instant.parse("2026-01-01T00:00:00Z"), ZoneOffset.UTC),
                () -> "c1a9e2f0-1234-4abc-8def-0123456789ab");
        return new ReplayService(props, b, b, factory);
    }

    private static Path tmp() throws Exception { return Files.createTempDirectory("replay-test"); }

    private static List<String> sample() {
        // deliberately out of chronological order, with a tie on dt=200000 and rows outside the window
        return List.of(
                ok("30", "300000"), ok("20", "200000"), ok("10", "200000"), ok("5", "50"), ok("99", "9999999"),
                ok("40", "86400"), ok("41", "7306520"));
    }

    @Test void publishesInChronologicalOrderWithContiguousOffsetsAndIdentityJoin() throws Exception {
        var b = new FakeBroker();
        var r = service(tmp(), b, false, 5L, sample(), List.of("1,1,a", "20,1,b")).run();
        assertEquals(5, r.rowsPublished());
        assertEquals(5, r.endOffsetAfter());
        assertEquals(List.of("40", "10", "20", "30", "41"), b.keys);   // dt asc, tie 10 before 20
        long prev = -1;
        for (String v : b.values) {
            JsonNode n = M.readTree(v);
            assertTrue(n.get("transaction_dt").longValue() >= prev);
            prev = n.get("transaction_dt").longValue();
        }
        assertTrue(M.readTree(b.values.get(2)).get("identity_metadata_present").booleanValue()); // id 20
        assertFalse(M.readTree(b.values.get(1)).get("identity_metadata_present").booleanValue()); // id 10
        assertEquals(1, b.flushes);
    }

    @Test void invalidCard1AnywhereInWindowPublishesNothing() throws Exception {
        var b = new FakeBroker();
        var lines = new ArrayList<>(sample());
        lines.add(tx("77", "400000", "1.0", "", "1", "1", "visa", "1", "1", "1"));
        var ex = assertThrows(ReplayException.class, () -> service(tmp(), b, false, null, lines, List.of()).run());
        assertTrue(ex.getMessage().contains("TransactionID 77"));
        assertTrue(ex.getMessage().contains("card1"));
        assertEquals(0, b.sendCalls.get());
    }

    @Test void kafkaFailureMidRunAbortsAndNamesTheTransaction() throws Exception {
        var b = new FakeBroker();
        b.failAtSend = 2;
        var ex = assertThrows(ReplayException.class, () -> service(tmp(), b, false, null, sample(), List.of()).run());
        assertTrue(ex.getMessage().contains("Publish failed at TransactionID 20"), ex.getMessage());
        assertTrue(ex.getMessage().contains("broker said no"));
        assertTrue(ex.getMessage().contains("delete and recreate"));
    }

    @Test void nonContiguousAckOffsetAbortsTheRun() throws Exception {
        var b = new FakeBroker(); b.offsetGapAtSend = 1;
        var ex = assertThrows(ReplayException.class, () -> service(tmp(), b, false, null, sample(), List.of()).run());
        assertTrue(ex.getMessage().contains("Unexpected ack"), ex.getMessage());
    }

    @Test void refusesNonEmptyTopic() throws Exception {
        var b = new FakeBroker(); b.initialEnd = 10;
        var ex = assertThrows(ReplayException.class, () -> service(tmp(), b, false, null, sample(), List.of()).run());
        assertTrue(ex.getMessage().contains("not empty"));
        assertEquals(0, b.sendCalls.get());
    }

    @Test void refusesWrongPartitionCountAndRetention() throws Exception {
        var b1 = new FakeBroker(); b1.partitions = 3;
        assertTrue(assertThrows(ReplayException.class, () -> service(tmp(), b1, false, null, sample(), List.of()).run()).getMessage().contains("partitions"));
        var b2 = new FakeBroker(); b2.retentionMs = "604800000";
        assertTrue(assertThrows(ReplayException.class, () -> service(tmp(), b2, false, null, sample(), List.of()).run()).getMessage().contains("retention.ms"));
        var b3 = new FakeBroker(); b3.retentionBytes = "1000";
        assertTrue(assertThrows(ReplayException.class, () -> service(tmp(), b3, false, null, sample(), List.of()).run()).getMessage().contains("retention.bytes"));
    }

    @Test void refusesMisconfiguredProducer() throws Exception {
        var b = new FakeBroker(); b.badConfig = true;
        assertThrows(IllegalStateException.class, () -> service(tmp(), b, false, null, sample(), List.of()).run());
        assertEquals(0, b.sendCalls.get());
    }

    @Test void dryRunPublishesNothingButStillChecksTopic() throws Exception {
        var b = new FakeBroker();
        var r = service(tmp(), b, true, 5L, sample(), List.of()).run();
        assertTrue(r.dryRun());
        assertEquals(0, b.sendCalls.get());
        b.partitions = 2;
        assertThrows(ReplayException.class, () -> service(tmp(), b, true, null, sample(), List.of()).run());
    }

    @Test void wrongExpectedRowCountPublishesNothing() throws Exception {
        var b = new FakeBroker();
        assertThrows(ReplayException.class, () -> service(tmp(), b, false, 295_270L, sample(), List.of()).run());
        assertEquals(0, b.sendCalls.get());
    }

    @Test void missingCsvFileIsReported() {
        var b = new FakeBroker();
        var props = new ReplayProperties(true, false, "/nope/tx.csv", "/nope/id.csv", 0, 1, null, "t", 5, 5, 3, 0);
        var s = new ReplayService(props, b, b, new TransactionEventFactory(Clock.systemUTC(), () -> "c1a9e2f0-1234-4abc-8def-0123456789ab"));
        assertTrue(assertThrows(ReplayException.class, s::run).getMessage().contains("CSV not found"));
    }
}
