package com.frauddetection.gateway.replay;

import static com.frauddetection.gateway.replay.TestData.*;
import static org.junit.jupiter.api.Assertions.*;

import com.frauddetection.gateway.domain.TransactionRow;
import java.io.StringReader;
import java.util.Set;
import org.junit.jupiter.api.Test;

class TransactionCsvReaderTest {
    private static TransactionCsvReader.ReadResult read(String body, Set<String> ids) {
        return TransactionCsvReader.read(new StringReader(TX_HEADER + "\n" + body), "test", ids, 86_400L, 7_306_520L);
    }

    @Test void emptyOptionalFieldsBecomeNullNotZero() {
        var r = read(tx("1", "100000", "10.0", "5", "", "", "", "", "", ""), Set.of());
        assertEquals(0, r.errorCount());
        TransactionRow row = r.rows().get(0);
        assertNull(row.card2()); assertNull(row.card3()); assertNull(row.card5());
        assertNull(row.addr1()); assertNull(row.addr2()); assertNull(row.card4());
        assertEquals(5, row.card1());
    }

    @Test void missingCard1IsRejectedNeverDefaulted() {
        var r = read(tx("1", "100000", "10.0", "", "1", "1", "visa", "1", "1", "1"), Set.of());
        assertEquals(1, r.errorCount());
        assertTrue(r.rows().isEmpty());
        assertTrue(r.errors().get(0).message().contains("card1"));
        assertEquals("1", r.errors().get(0).transactionId());
    }

    @Test void nonNumericCard1IsRejected() {
        var r = read(tx("1", "100000", "10.0", "abc", "1", "1", "visa", "1", "1", "1"), Set.of());
        assertEquals(1, r.errorCount());
        assertTrue(r.rows().isEmpty());
    }

    @Test void windowIsInclusiveAtBothEnds() {
        String body = String.join("\n", ok("1", "86399"), ok("2", "86400"), ok("3", "7306520"), ok("4", "7306521"));
        var r = read(body, Set.of());
        assertEquals(2, r.rows().size());
        assertEquals("2", r.rows().get(0).transactionId());
        assertEquals("3", r.rows().get(1).transactionId());
        assertEquals(2, r.outsideWindow());
        assertEquals(4, r.totalRecords());
    }

    @Test void defectInOutOfWindowRowIsNotAnError() {
        var r = read(tx("1", "5", "10.0", "", "", "", "", "", "", ""), Set.of());
        assertEquals(0, r.errorCount());
        assertEquals(1, r.outsideWindow());
    }

    @Test void unparseableTransactionDtIsAnErrorEvenIfWindowUnknown() {
        var r = read(tx("1", "soon", "10.0", "5", "", "", "", "", "", ""), Set.of());
        assertEquals(1, r.errorCount());
    }

    @Test void identityJoinSetsFlagByTransactionId() {
        String body = String.join("\n", ok("10", "100000"), ok("11", "100001"));
        var r = read(body, Set.of("11"));
        assertFalse(r.rows().get(0).identityMetadataPresent());
        assertTrue(r.rows().get(1).identityMetadataPresent());
    }

    @Test void shortRowIsAnError() {
        var r = read("1,0,100000,10.0,W,5\n", Set.of());
        assertEquals(1, r.errorCount());
    }

    @Test void missingRequiredColumnFailsFast() {
        var ex = assertThrows(ReplayException.class, () -> TransactionCsvReader.read(
                new StringReader("TransactionID,TransactionDT\n1,100000\n"), "t", Set.of(), 0, 10));
        assertTrue(ex.getMessage().contains("missing required column"));
    }

    @Test void isFraudColumnIsNeverCarried() {
        // TransactionRow has no label field at all; this documents that the value 1 in isFraud is ignored.
        String line = "1,1,100000,10.0,W,5,,,visa,,debit,,";
        var r = read(line, Set.of());
        assertEquals(0, r.errorCount());
        assertEquals(1, r.rows().size());
    }

    @Test void identityLoaderReadsOnlyTransactionIdAndHandlesQuotedFields() {
        String csv = ID_HEADER + "\n1,5.0,\"SM-G950F, Build/NRD90M\"\n2,5.0,iOS\n";
        assertEquals(Set.of("1", "2"), IdentityIdLoader.load(new StringReader(csv), "t"));
    }

    @Test void identityLoaderRejectsBadId() {
        assertThrows(ReplayException.class, () -> IdentityIdLoader.load(new StringReader(ID_HEADER + "\nx,1,a\n"), "t"));
    }
}
