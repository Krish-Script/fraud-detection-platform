package com.frauddetection.gateway.replay;

import com.frauddetection.gateway.domain.TransactionRow;
import java.util.List;
import java.util.Map;

/** The rows to publish, in publish order, plus facts worth logging and recording. */
record ReplayPlan(
        List<TransactionRow> rows,
        boolean csvOrderAlreadyChronological,
        long rowsSharingTimestampWithPrevious,
        long firstTransactionDt,
        long lastTransactionDt,
        long identityMetadataPresentCount,
        Map<String, Long> nullCounts) {}
