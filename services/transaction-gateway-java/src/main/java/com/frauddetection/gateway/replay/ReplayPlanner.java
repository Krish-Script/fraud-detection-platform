package com.frauddetection.gateway.replay;

import com.frauddetection.gateway.domain.TransactionRow;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Orders the window and enforces whole-set invariants before anything is published.
 *
 * <p>Publish order: TransactionDT ascending, ties broken by TransactionID ascending (numeric).
 * The contract fixes the consumer-side key (transaction_dt, kafka_offset) but defines no simulator
 * tie-break; this one is a documented gap-fill. It is deterministic and does not change any feature
 * value, because rows with equal transaction_dt never see each other (strict prior &lt; current).
 */
final class ReplayPlanner {
    static final Comparator<TransactionRow> ORDER =
            Comparator.comparingLong(TransactionRow::transactionDt)
                    .thenComparing(TransactionRow::transactionId, CsvValues::compareCanonicalIds);

    private ReplayPlanner() {}

    static ReplayPlan plan(List<TransactionRow> input, Long expectedRowCount) {
        if (input.isEmpty()) {
            throw new ReplayException("No rows fall inside the configured TransactionDT window; nothing to replay");
        }
        if (expectedRowCount != null && input.size() != expectedRowCount) {
            throw new ReplayException("Window row count is " + input.size() + " but replay.expected-row-count is "
                    + expectedRowCount + " (feature_contract.md section A). Refusing to publish a different window.");
        }
        Set<String> seen = new HashSet<>();
        List<String> dups = new ArrayList<>();
        for (TransactionRow r : input) {
            if (!seen.add(r.transactionId()) && dups.size() < 5) dups.add(r.transactionId());
        }
        if (!dups.isEmpty()) {
            throw new ReplayException("Duplicate TransactionID in window (first few: " + dups
                    + "). The engine would skip duplicates and silently diverge from offline features.");
        }

        boolean sorted = true;
        for (int i = 1; i < input.size(); i++) {
            if (ORDER.compare(input.get(i - 1), input.get(i)) > 0) { sorted = false; break; }
        }
        List<TransactionRow> rows = new ArrayList<>(input);
        if (!sorted) rows.sort(ORDER);

        long ties = 0, identity = 0, n2 = 0, n3 = 0, n5 = 0, a1 = 0, a2 = 0, c4 = 0;
        for (int i = 0; i < rows.size(); i++) {
            TransactionRow r = rows.get(i);
            if (i > 0 && rows.get(i - 1).transactionDt() == r.transactionDt()) ties++;
            if (r.identityMetadataPresent()) identity++;
            if (r.card2() == null) n2++;
            if (r.card3() == null) n3++;
            if (r.card5() == null) n5++;
            if (r.addr1() == null) a1++;
            if (r.addr2() == null) a2++;
            if (r.card4() == null) c4++;
        }
        Map<String, Long> nulls = new LinkedHashMap<>();
        nulls.put("card2", n2); nulls.put("card3", n3); nulls.put("card5", n5);
        nulls.put("addr1", a1); nulls.put("addr2", a2); nulls.put("card4", c4);
        return new ReplayPlan(rows, sorted, ties, rows.get(0).transactionDt(),
                rows.get(rows.size() - 1).transactionDt(), identity, nulls);
    }
}
