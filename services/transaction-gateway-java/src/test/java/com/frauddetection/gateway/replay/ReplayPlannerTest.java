package com.frauddetection.gateway.replay;

import static org.junit.jupiter.api.Assertions.*;

import com.frauddetection.gateway.domain.TransactionRow;
import java.util.List;
import org.junit.jupiter.api.Test;

class ReplayPlannerTest {
    private static TransactionRow row(String id, long dt) {
        return new TransactionRow(1, id, dt, 1.0, 1, null, null, null, null, null, null, false);
    }

    @Test void alreadyChronologicalInputKeepsOrderAndIsFlagged() {
        var p = ReplayPlanner.plan(List.of(row("1", 10), row("2", 20), row("3", 30)), null);
        assertTrue(p.csvOrderAlreadyChronological());
        assertEquals(List.of("1", "2", "3"), p.rows().stream().map(TransactionRow::transactionId).toList());
    }

    @Test void unsortedInputIsSortedByDtAscending() {
        var p = ReplayPlanner.plan(List.of(row("3", 30), row("1", 10), row("2", 20)), null);
        assertFalse(p.csvOrderAlreadyChronological());
        assertEquals(List.of("1", "2", "3"), p.rows().stream().map(TransactionRow::transactionId).toList());
        assertEquals(10, p.firstTransactionDt());
        assertEquals(30, p.lastTransactionDt());
    }

    @Test void equalDtTieBrokenByNumericTransactionId() {
        var p = ReplayPlanner.plan(List.of(row("10", 50), row("9", 50), row("100", 50), row("1", 40)), null);
        assertEquals(List.of("1", "9", "10", "100"), p.rows().stream().map(TransactionRow::transactionId).toList());
        assertEquals(2, p.rowsSharingTimestampWithPrevious());
    }

    @Test void outputIsNeverDecreasingInDt() {
        var in = new java.util.ArrayList<TransactionRow>();
        java.util.Random rnd = new java.util.Random(42);
        for (int i = 0; i < 2000; i++) in.add(row(Integer.toString(i), rnd.nextInt(100)));
        var out = ReplayPlanner.plan(in, 2000L).rows();
        for (int i = 1; i < out.size(); i++) assertTrue(out.get(i - 1).transactionDt() <= out.get(i).transactionDt());
    }

    @Test void duplicateTransactionIdRejected() {
        assertThrows(ReplayException.class, () -> ReplayPlanner.plan(List.of(row("1", 10), row("1", 11)), null));
    }

    @Test void expectedCountMismatchRejected() {
        assertThrows(ReplayException.class, () -> ReplayPlanner.plan(List.of(row("1", 10)), 2L));
    }

    @Test void emptyWindowRejected() {
        assertThrows(ReplayException.class, () -> ReplayPlanner.plan(List.of(), null));
    }
}
