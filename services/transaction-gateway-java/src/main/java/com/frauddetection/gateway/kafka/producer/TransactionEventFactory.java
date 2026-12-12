// services\transaction-gateway-java\src\main\java\com\frauddetection\gateway\kafka\producer\TransactionEventFactory.java
package com.frauddetection.gateway.kafka.producer;

import com.frauddetection.gateway.domain.TransactionEvent;
import com.frauddetection.gateway.domain.TransactionRow;
import java.time.Clock;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.function.Supplier;

/**
 * Maps a validated row to the contract payload. Wire-only metadata is assigned here at publish time:
 * a fresh UUID event_id and the wall-clock event_published_at_utc (operational only; never used for
 * ordering or features).
 */
public final class TransactionEventFactory {
    private static final DateTimeFormatter TS =
            DateTimeFormatter.ofPattern("uuuu-MM-dd'T'HH:mm:ss.SSS'Z'").withZone(ZoneOffset.UTC);

    private final Clock clock;
    private final Supplier<String> eventIds;

    public TransactionEventFactory(Clock clock, Supplier<String> eventIds) {
        this.clock = clock;
        this.eventIds = eventIds;
    }

    public TransactionEvent create(TransactionRow r) {
        return new TransactionEvent(
                TransactionEvent.SCHEMA_VERSION, eventIds.get(), r.transactionId(), r.transactionDt(),
                TS.format(clock.instant()), r.transactionAmt(), r.card1(), r.card2(), r.card3(), r.card5(),
                r.addr1(), r.addr2(), r.card4(), r.identityMetadataPresent());
    }
}
