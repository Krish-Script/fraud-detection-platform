package com.frauddetection.gateway.orchestration;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadFeature;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.DateTimeException;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Read-only view of one {@code feature.vector} value, used ONLY to decide whether the existing-prediction
 * shortcut may be considered. It is not a validator: Python stays authoritative. The input array is never
 * modified and is what gets forwarded.
 *
 * <p>A record is "safe" when it is strict UTF-8, one JSON object with no trailing tokens and no duplicate
 * keys at any depth (compared after unescaping), has a non-empty string {@code transaction_id} and a valid
 * UTC {@code computed_at_utc}. Anything else is "unsafe": no lookup, forward to Python.
 *
 * @param transactionId null unless safe
 * @param coreSha256    SHA-256 of the raw bytes minus the computed_at_utc value token; null unless safe
 * @param fields        decoded top-level scalar values; empty unless safe
 * @param unsafeReason  null when safe
 */
public record RawVector(String transactionId, String rawSha256, String coreSha256,
                        Map<String, Object> fields, String unsafeReason) {

    /** Same limit as the scoring service. */
    static final int MAX_BYTES = 65_536;

    private static final JsonFactory FACTORY =
            JsonFactory.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).build();

    /** Mirrors the C++ encoder's isIso8601Utc: YYYY-MM-DDTHH:MM:SS[.f{1,9}]Z, no leap second. */
    private static final Pattern UTC =
            Pattern.compile("([0-9]{4})-([0-9]{2})-([0-9]{2})T([0-9]{2}):([0-9]{2}):([0-9]{2})(?:\\.[0-9]{1,9})?Z");

    /** Marks a nested object/array (only possible in unknown extra keys). */
    private static final Object NON_SCALAR = new Object();

    public boolean safe() {
        return unsafeReason == null;
    }

    public static String sha256Hex(byte[] bytes) {
        return HexFormat.of().formatHex(sha256().digest(bytes));
    }

    public static RawVector inspect(byte[] raw) {
        String rawSha = sha256Hex(raw);
        if (raw.length > MAX_BYTES) return unsafe(rawSha, "larger than " + MAX_BYTES + " bytes");
        for (byte b : raw) {
            // Never legal in UTF-8 JSON; rejecting it also stops Jackson auto-detecting UTF-16/32.
            if (b == 0) return unsafe(rawSha, "NUL byte");
        }
        if (raw.length >= 3 && raw[0] == (byte) 0xEF && raw[1] == (byte) 0xBB && raw[2] == (byte) 0xBF) {
            return unsafe(rawSha, "byte order mark");
        }
        try {
            StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(raw));
        } catch (CharacterCodingException e) {
            return unsafe(rawSha, "not valid UTF-8");
        }

        Map<String, Object> fields = new LinkedHashMap<>();
        int stampStart = -1;
        try (JsonParser p = FACTORY.createParser(raw)) {
            if (p.nextToken() != JsonToken.START_OBJECT) return unsafe(rawSha, "not a JSON object");
            JsonToken t;
            while ((t = p.nextToken()) != JsonToken.END_OBJECT) {
                if (t != JsonToken.FIELD_NAME) return unsafe(rawSha, "truncated JSON");
                String name = p.getCurrentName();
                JsonToken v = p.nextToken();
                if (v == null) return unsafe(rawSha, "truncated JSON");
                switch (v) {
                    case VALUE_STRING -> {
                        if (name.equals("computed_at_utc")) {
                            stampStart = (int) p.getTokenLocation().getByteOffset();
                        }
                        String s = p.getText();
                        if (!StandardCharsets.UTF_8.newEncoder().canEncode(s)) {
                            return unsafe(rawSha, "unpaired surrogate in a string");
                        }
                        fields.put(name, s);
                    }
                    case VALUE_NUMBER_INT -> fields.put(name,
                            p.getNumberType() == JsonParser.NumberType.BIG_INTEGER
                                    ? p.getBigIntegerValue() : (Object) p.getLongValue());
                    case VALUE_NUMBER_FLOAT -> fields.put(name, p.getDoubleValue());
                    case VALUE_TRUE -> fields.put(name, Boolean.TRUE);
                    case VALUE_FALSE -> fields.put(name, Boolean.FALSE);
                    case VALUE_NULL -> fields.put(name, null);
                    case START_OBJECT, START_ARRAY -> {
                        p.skipChildren(); // still tokenises, so nested duplicate keys are detected
                        fields.put(name, NON_SCALAR);
                    }
                    default -> {
                        return unsafe(rawSha, "unexpected token " + v);
                    }
                }
            }
            if (p.nextToken() != null) return unsafe(rawSha, "trailing content after the object");
        } catch (IOException e) {
            return unsafe(rawSha, "not strict JSON (" + e.getClass().getSimpleName() + ")");
        }

        if (!(fields.get("transaction_id") instanceof String id) || id.isEmpty()) {
            return unsafe(rawSha, "no non-empty string transaction_id");
        }
        if (!(fields.get("computed_at_utc") instanceof String stamp) || !isUtcTimestamp(stamp)) {
            return unsafe(rawSha, "computed_at_utc is missing or not a UTC timestamp");
        }
        if (stampStart < 0 || stampStart >= raw.length || raw[stampStart] != '"') {
            return unsafe(rawSha, "cannot locate computed_at_utc");
        }
        int i = stampStart + 1;
        while (i < raw.length && raw[i] != '"') {
            i += raw[i] == '\\' ? 2 : 1;
        }
        MessageDigest core = sha256();
        core.update(raw, 0, stampStart);
        core.update(raw, i + 1, raw.length - i - 1);
        return new RawVector(id, rawSha, HexFormat.of().formatHex(core.digest()),
                Collections.unmodifiableMap(fields), null);
    }

    static boolean isUtcTimestamp(String s) {
        Matcher m = UTC.matcher(s);
        if (!m.matches()) return false;
        try {
            LocalDateTime.of(num(m, 1), num(m, 2), num(m, 3), num(m, 4), num(m, 5), num(m, 6));
            return true;
        } catch (DateTimeException e) {
            return false;
        }
    }

    private static int num(Matcher m, int group) {
        return Integer.parseInt(m.group(group));
    }

    private static RawVector unsafe(String rawSha, String reason) {
        return new RawVector(null, rawSha, null, Map.of(), reason);
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
