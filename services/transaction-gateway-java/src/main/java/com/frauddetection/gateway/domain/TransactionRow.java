// services\transaction-gateway-java\src\main\java\com\frauddetection\gateway\domain\TransactionRow.java
package com.frauddetection.gateway.domain;

/**
 * One validated, in-window row of {@code train_transaction.csv}, already joined against
 * {@code train_identity.csv}. Carries only the fields the {@code transaction.events} contract allows;
 * {@code isFraud} is never read (methodology lock 1).
 *
 * @param csvRecordNumber 1-based record number in the source file (header excluded), for diagnostics
 */
public record TransactionRow(
        long csvRecordNumber,
        String transactionId,
        long transactionDt,
        double transactionAmt,
        int card1,
        Integer card2,
        Integer card3,
        Integer card5,
        Integer addr1,
        Integer addr2,
        String card4,
        boolean identityMetadataPresent) {}
