package com.frauddetection.gateway.orchestration;

import static com.frauddetection.gateway.orchestration.Vectors.STAMP;
import static com.frauddetection.gateway.orchestration.Vectors.bytes;
import static com.frauddetection.gateway.orchestration.Vectors.json;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class RawVectorTest {

    private static final String BASE = json("3282270");

    private static void unsafe(byte[] raw) {
        RawVector v = RawVector.inspect(raw);
        assertFalse(v.safe(), () -> "expected unsafe: " + new String(raw));
        assertNull(v.transactionId());
        assertNull(v.coreSha256());
    }

    @Test
    void safeRecordYieldsIdAndLeavesBytesUntouched() {
        byte[] raw = bytes(BASE);
        byte[] copy = raw.clone();
        RawVector v = RawVector.inspect(raw);
        assertTrue(v.safe(), v.unsafeReason());
        assertEquals("3282270", v.transactionId());
        assertArrayEquals(copy, raw);
    }

    @Test
    void coreHashIsTheBytesMinusOnlyTheTimestampValueToken() {
        RawVector v = RawVector.inspect(bytes(BASE));
        String without = BASE.replace("\"" + STAMP + "\"", "");
        assertEquals(RawVector.sha256Hex(bytes(without)), v.coreSha256());
    }

    @Test
    void onlyTheTimestampMayDifferWithinOneCoreHash() {
        String core = RawVector.inspect(bytes(BASE)).coreSha256();
        assertEquals(core, RawVector.inspect(bytes(BASE.replace(STAMP, "2027-01-01T00:00:00Z"))).coreSha256());
        for (String changed : new String[] {
                BASE.replace("128.5", "128.50"),                        // formatting only
                BASE.replace("128.5", "128.6"),
                BASE.replace(",\"card4\"", ", \"card4\""),              // whitespace
                BASE.replace("\"card4\":null,\"identity_info_present\":false",
                        "\"identity_info_present\":false,\"card4\":null"), // key order
                BASE + " "}) {
            assertNotEquals(core, RawVector.inspect(bytes(changed)).coreSha256(), changed);
        }
    }

    @Test
    void offsetsStayCorrectAfterMultiByteCharacters() {
        String utf8 = BASE.replace("\"card4\":null", "\"card4\":\"vísa€\"")
                .replace("\"schema_version\":\"1.0.0\",", "\"schema_version\":\"1.0.0\",\"näme\":\"😀\",");
        RawVector v = RawVector.inspect(bytes(utf8));
        assertTrue(v.safe(), v.unsafeReason());
        assertEquals(RawVector.sha256Hex(bytes(utf8.replace("\"" + STAMP + "\"", ""))), v.coreSha256());
    }

    @Test
    void escapedSpellingOfTheTimestampValueIsExcludedToo() {
        // the VALUE spelled with an escape decodes to a valid timestamp; the whole token is excluded
        String escaped = BASE.replace("\"" + STAMP + "\"", "\"\\u0032026-09-13T14:02:31.402Z\"");
        assertEquals(RawVector.inspect(bytes(BASE)).coreSha256(), RawVector.inspect(bytes(escaped)).coreSha256());
    }

    @Test
    void duplicateKeysAreUnsafeAtAnyDepthAndInAnySpelling() {
        unsafe(bytes(BASE.replace("\"transaction_dt\"", "\"transaction_id\":\"1\",\"transaction_dt\"")));
        unsafe(bytes(BASE.replace("\"transaction_dt\"", "\"transaction\\u005fid\":\"1\",\"transaction_dt\"")));
        unsafe(bytes(BASE.replace("\"transaction_dt\"",
                "\"computed_at_utc\":\"" + STAMP + "\",\"transaction_dt\"")));
        unsafe(bytes(BASE.replace("\"transaction_dt\"", "\"x\":{\"a\":1,\"a\":2},\"transaction_dt\"")));
        unsafe(bytes(BASE.replace("\"transaction_dt\"", "\"x\":[{\"a\":1,\"a\":2}],\"transaction_dt\"")));
    }

    @Test
    void nestedKeysDoNotCountAsTopLevel() {
        String nestedOnly = BASE.replace("\"transaction_id\":\"3282270\"", "\"x\":{\"transaction_id\":\"3282270\"}");
        unsafe(bytes(nestedOnly));
    }

    @Test
    void identifierAndTimestampRules() {
        unsafe(bytes(BASE.replace("\"3282270\"", "3282270")));
        unsafe(bytes(BASE.replace("\"3282270\"", "\"\"")));
        unsafe(bytes(BASE.replace("\"3282270\"", "\"\\ud800\"")));
        unsafe(bytes(BASE.replace("\"computed_at_utc\":\"" + STAMP + "\",", "")));
        unsafe(bytes(BASE.replace("\"" + STAMP + "\"", "null")));
        for (String bad : new String[] {"", "yesterday", "2026-09-13T14:02:31", "2026-09-13T14:02:31+00:00",
                "2026-02-30T00:00:00Z", "2026-09-13T24:00:00Z", "2026-09-13T14:02:60Z",
                "2026-09-13T14:02:31.1234567890Z"}) {
            unsafe(bytes(BASE.replace(STAMP, bad)));
        }
    }

    @Test
    void anythingThatIsNotStrictUtf8JsonIsUnsafe() {
        unsafe(new byte[0]);
        unsafe(bytes("[1]"));
        unsafe(bytes(BASE + "{}"));
        unsafe(bytes(BASE + "x"));
        unsafe(bytes(BASE.substring(0, BASE.length() - 1)));
        unsafe(bytes("\uFEFF" + BASE));
        unsafe(BASE.getBytes(java.nio.charset.StandardCharsets.UTF_16LE));
        unsafe(bytes(BASE.replace("128.5", "NaN")));
        unsafe(bytes(BASE.replace("128.5", "Infinity")));
        unsafe(bytes(BASE + " ".repeat(65_536)));
        byte[] badUtf8 = bytes(BASE.replace("\"card4\":null", "\"card4\":\"ab\""));
        badUtf8[new String(badUtf8).indexOf("\"ab\"") + 1] = (byte) 0xC0;
        unsafe(badUtf8);
    }
}
