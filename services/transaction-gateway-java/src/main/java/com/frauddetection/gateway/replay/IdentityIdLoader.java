package com.frauddetection.gateway.replay;

import java.io.IOException;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Set;
import org.apache.commons.csv.CSVFormat;
import org.apache.commons.csv.CSVParser;
import org.apache.commons.csv.CSVRecord;

/** Reads only the TransactionID column of train_identity.csv: membership defines identity_metadata_present. */
final class IdentityIdLoader {
    private static final CSVFormat FORMAT =
            CSVFormat.DEFAULT.builder().setHeader().setSkipHeaderRecord(true).setAllowDuplicateHeaderNames(false).build();

    private IdentityIdLoader() {}

    static Set<String> load(Path file) {
        try (Reader r = Files.newBufferedReader(file, StandardCharsets.UTF_8)) {
            return load(r, file.toString());
        } catch (IOException e) {
            throw new ReplayException("Cannot read identity CSV " + file + ": " + e.getMessage(), e);
        }
    }

    static Set<String> load(Reader reader, String label) {
        Set<String> ids = new HashSet<>();
        try (CSVParser parser = FORMAT.parse(reader)) {
            if (!parser.getHeaderMap().containsKey("TransactionID")) {
                throw new ReplayException("Identity CSV " + label + " has no TransactionID column");
            }
            for (CSVRecord rec : parser) {
                try {
                    ids.add(CsvValues.parseTransactionId(rec.get("TransactionID")));
                } catch (IllegalArgumentException e) {
                    throw new ReplayException(
                            "Identity CSV " + label + " record " + rec.getRecordNumber() + ": " + e.getMessage());
                }
            }
        } catch (IOException | IllegalArgumentException | IllegalStateException e) {
            if (e instanceof ReplayException) throw (ReplayException) e;
            throw new ReplayException("Cannot parse identity CSV " + label + ": " + e.getMessage(), e);
        }
        return ids;
    }
}
