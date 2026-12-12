package com.frauddetection.gateway.replay;

import java.util.regex.Pattern;

/**
 * Strict scalar parsing for the IEEE-CIS CSV. Nothing is coerced: a value either parses exactly or
 * the caller gets an {@link IllegalArgumentException} naming the offending text.
 *
 * <p>The raw Kaggle files store integer-valued columns such as card2/addr1 as floats ("111.0"); that
 * form is accepted, a fractional value ("111.5") or exponent form ("1e3") is not.
 */
final class CsvValues {
    private static final Pattern INTEGRAL = Pattern.compile("-?[0-9]+(\\.0+)?");
    private static final Pattern DECIMAL = Pattern.compile("-?[0-9]+(\\.[0-9]+)?");
    private static final Pattern CANONICAL_ID = Pattern.compile("0|[1-9][0-9]*");

    private CsvValues() {}

    static long parseIntegral(String raw, long min, long max) {
        if (raw == null || raw.isEmpty()) {
            throw new IllegalArgumentException("value is empty");
        }
        if (!INTEGRAL.matcher(raw).matches()) {
            throw new IllegalArgumentException("not an integer: '" + raw + "'");
        }
        int dot = raw.indexOf('.');
        String digits = dot < 0 ? raw : raw.substring(0, dot);
        long v;
        try {
            v = Long.parseLong(digits);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("integer out of int64 range: '" + raw + "'");
        }
        if (v < min || v > max) {
            throw new IllegalArgumentException("integer out of range [" + min + ", " + max + "]: '" + raw + "'");
        }
        return v;
    }

    /** Empty string is the CSV's missing value and maps to {@code null}; anything else must parse. */
    static Integer parseNullableInt32(String raw) {
        if (raw == null || raw.isEmpty()) {
            return null;
        }
        return (int) parseIntegral(raw, Integer.MIN_VALUE, Integer.MAX_VALUE);
    }

    static double parseAmount(String raw) {
        if (raw == null || raw.isEmpty()) {
            throw new IllegalArgumentException("value is empty");
        }
        if (!DECIMAL.matcher(raw).matches()) {
            throw new IllegalArgumentException("not a plain decimal number: '" + raw + "'");
        }
        double v = Double.parseDouble(raw);
        if (!Double.isFinite(v)) {
            throw new IllegalArgumentException("amount is not finite: '" + raw + "'");
        }
        return v;
    }

    /** TransactionID travels as a JSON string; require canonical decimal digits so ordering is well defined. */
    static String parseTransactionId(String raw) {
        if (raw == null || !CANONICAL_ID.matcher(raw).matches()) {
            throw new IllegalArgumentException("TransactionID is not a canonical non-negative integer: '" + raw + "'");
        }
        return raw;
    }

    /** Numeric order of two canonical ids without parsing: shorter is smaller, else lexicographic. */
    static int compareCanonicalIds(String a, String b) {
        if (a.length() != b.length()) {
            return Integer.compare(a.length(), b.length());
        }
        return a.compareTo(b);
    }
}
