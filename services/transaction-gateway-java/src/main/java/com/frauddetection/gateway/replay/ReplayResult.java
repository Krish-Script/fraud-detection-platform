package com.frauddetection.gateway.replay;

/** Outcome of a successful run. {@code endOffsetAfter} is -1 for a dry run. */
public record ReplayResult(
        boolean dryRun, long rowsPlanned, long rowsPublished, long firstTransactionDt, long lastTransactionDt,
        long endOffsetAfter) {}
