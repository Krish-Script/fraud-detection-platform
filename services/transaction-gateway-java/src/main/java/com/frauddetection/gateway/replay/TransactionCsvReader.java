// services\transaction-gateway-java\src\main\java\com\frauddetection\gateway\replay\TransactionCsvReader.java
package com.frauddetection.gateway.replay;

import com.frauddetection.gateway.domain.TransactionRow;
import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;

/**
 * Streams train_transaction.csv once, keeping only in-window rows as compact {@link TransactionRow}s.
 *
 * <p>Policy: TransactionDT is parsed first. A row outside [minDt, maxDt] is counted and dropped
 * without validating its other fields (a defect in a row that will never be published is not a reason
 * to abort). Every in-window row must validate completely; failures are collected (all of them
 * counted, the first {@value #MAX_REPORTED} kept) and the caller must refuse to publish anything.
 * {@code isFraud} is never read.
 */
final class TransactionCsvReader {
    static final int MAX_REPORTED = 50;
    private static final List<String> REQUIRED =
            List.of("TransactionID", "TransactionDT", "TransactionAmt", "card1", "card2", "card3", "card4",
                    "card5", "addr1", "addr2");
    private static final CSVFormat FORMAT =
            CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).setAllowDuplicateHeaderNames(false).build();

    record RowError(long recordNumber, String transactionId, String message) {}

    record ReadResult(
            List<TransactionRow> rows, List<RowError> errors, long errorCount, long totalRecords, long outsideWindow) {}

    private TransactionCsvReader() {}

    static ReadResult read(Path file, Set<String> identityIds, long minDt, long maxDt) {
        try (Reader r = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            return read(r, file.toString(), identityIds, minDt, maxDt);
        } catch (IOException e) {
            throw new ReplayException("Cannot read transaction CSV " + file + ": " + e.getMessage(), e);
        }
    }

    static ReadResult read(Reader reader, String label, Set<String> identityIds, long minDt, long maxDt) {
        List<TransactionRow> rows = new ArrayList<>();
        List<RowError> errors = new ArrayList<>();
        long errorCount = 0, total = 0, outside = 0;
        try (CSVParser parser = FORMAT.parse(reader)) {
            for (String col : REQUIRED) {
                if (!parser.getHeaderMap().containsKey(col)) {
                    throw new ReplayException("Transaction CSV " + label + " is missing required column " + col);
                }
            }
            for (CSVRecord rec : parser) {
                total++;
                long n = rec.getRecordNumber();
                if (!rec.isConsistent()) {
                    errorCount++;
                    addError(errors, new RowError(n, null, "column count differs from header"));
                    continue;
                }
                String rawId = rec.get("TransactionID");
                long dt;
                try {
                    dt = CsvValues.parseIntegral(rec.get("TransactionDT"), Long.MIN_VALUE, Long.MAX_VALUE);
                } catch (IllegalArgumentException e) {
                    errorCount++;
                    addError(errors, new RowError(n, rawId, "TransactionDT: " + e.getMessage()));
                    continue;
                }
                if (dt < minDt || dt > maxDt) {
                    outside++;
                    continue;
                }
                List<String> problems = new ArrayList<>();
                String id = null;
                double amt = 0;
                int card1 = 0;
                Integer card2 = null, card3 = null, card5 = null, addr1 = null, addr2 = null;
                try { id = CsvValues.parseTransactionId(rawId); } catch (IllegalArgumentException e) { problems.add(e.getMessage()); }
                try { amt = CsvValues.parseAmount(rec.get("TransactionAmt")); } catch (IllegalArgumentException e) { problems.add("TransactionAmt: " + e.getMessage()); }
                String rawCard1 = rec.get("card1");
                if (rawCard1.isEmpty()) {
                    problems.add("card1 is missing; the contract requires a non-null card1 and it is never defaulted");
                } else {
                    try { card1 = (int) CsvValues.parseIntegral(rawCard1, Integer.MIN_VALUE, Integer.MAX_VALUE); } catch (IllegalArgumentException e) { problems.add("card1: " + e.getMessage()); }
                }
                try { card2 = CsvValues.parseNullableInt32(rec.get("card2")); } catch (IllegalArgumentException e) { problems.add("card2: " + e.getMessage()); }
                try { card3 = CsvValues.parseNullableInt32(rec.get("card3")); } catch (IllegalArgumentException e) { problems.add("card3: " + e.getMessage()); }
                try { card5 = CsvValues.parseNullableInt32(rec.get("card5")); } catch (IllegalArgumentException e) { problems.add("card5: " + e.getMessage()); }
                try { addr1 = CsvValues.parseNullableInt32(rec.get("addr1")); } catch (IllegalArgumentException e) { problems.add("addr1: " + e.getMessage()); }
                try { addr2 = CsvValues.parseNullableInt32(rec.get("addr2")); } catch (IllegalArgumentException e) { problems.add("addr2: " + e.getMessage()); }
                String rawCard4 = rec.get("card4");
                String card4 = rawCard4.isEmpty() ? null : rawCard4.intern();
                if (!problems.isEmpty()) {
                    errorCount++;
                    addError(errors, new RowError(n, rawId, String.join("; ", problems)));
                    continue;
                }
                rows.add(new TransactionRow(n, id, dt, amt, card1, card2, card3, card5, addr1, addr2, card4,
                        identityIds.contains(id)));
            }
        } catch (IOException | IllegalArgumentException | IllegalStateException e) {
            throw new ReplayException("Cannot parse transaction CSV " + label + ": " + e.getMessage(), e);
        } catch (RuntimeException e) {
            if (e instanceof ReplayException) throw e;
            throw new ReplayException("Cannot parse transaction CSV " + label + ": " + e.getMessage(), e);
        }
        return new ReadResult(rows, errors, errorCount, total, outside);
    }

    private static void addError(List<RowError> errors, RowError e) {
        if (errors.size() < MAX_REPORTED) errors.add(e);
    }
}
