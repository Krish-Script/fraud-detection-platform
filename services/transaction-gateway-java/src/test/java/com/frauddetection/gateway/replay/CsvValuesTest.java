package com.frauddetection.gateway.replay;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

class CsvValuesTest {
    @Test void acceptsFloatFormattedIntegers() {
        assertEquals(111, CsvValues.parseNullableInt32("111.0"));
        assertEquals(315, CsvValues.parseNullableInt32("315.00"));
        assertEquals(13926, CsvValues.parseNullableInt32("13926"));
    }
    @Test void emptyIsNullNotZero() { assertNull(CsvValues.parseNullableInt32("")); assertNull(CsvValues.parseNullableInt32(null)); }
    @Test void rejectsFractionExponentAndGarbage() {
        for (String bad : new String[] {"111.5", "1e3", "abc", " 5", "NaN", "0x10", "--1", "1.0.0"}) {
            assertThrows(IllegalArgumentException.class, () -> CsvValues.parseNullableInt32(bad), bad);
        }
    }
    @Test void rejectsInt32Overflow() { assertThrows(IllegalArgumentException.class, () -> CsvValues.parseNullableInt32("2147483648")); }
    @Test void amountMustBePlainFiniteDecimal() {
        assertEquals(68.5, CsvValues.parseAmount("68.5"));
        assertEquals(59.0, CsvValues.parseAmount("59"));
        for (String bad : new String[] {"", "NaN", "Infinity", "1e5", "1.0d", "0x1p3", "1,5"}) {
            assertThrows(IllegalArgumentException.class, () -> CsvValues.parseAmount(bad), bad);
        }
    }
    @Test void transactionIdMustBeCanonicalDigits() {
        assertEquals("2987000", CsvValues.parseTransactionId("2987000"));
        for (String bad : new String[] {"", "0123", "2987000.0", "-1", "a1"}) {
            assertThrows(IllegalArgumentException.class, () -> CsvValues.parseTransactionId(bad), bad);
        }
    }
    @Test void idComparisonIsNumericNotLexicographic() {
        assertTrue(CsvValues.compareCanonicalIds("9", "10") < 0);
        assertTrue(CsvValues.compareCanonicalIds("2987001", "2987000") > 0);
        assertEquals(0, CsvValues.compareCanonicalIds("5", "5"));
    }
}
