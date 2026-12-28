package com.frauddetection.gateway.replay;

import com.frauddetection.gateway.domain.TransactionEvent;
import com.frauddetection.gateway.domain.TransactionRow;
import com.frauddetection.gateway.kafka.producer.EventJson;
import com.frauddetection.gateway.kafka.producer.EventSender;
import com.frauddetection.gateway.kafka.producer.TopicInspector;
import com.frauddetection.gateway.kafka.producer.TopicInspector.TopicState;
import com.frauddetection.gateway.kafka.producer.TransactionEventFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.LongSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Service;

/**
 * Replay orchestration: load -> validate everything -> plan order -> preflight the topic -> publish.
 *
 * <p>Failure model: all CSV problems are found before the first publish, so a bad row can never leave a
 * half-written log. Any publish failure aborts the run at once. After a failed or partial publish the
 * topic is NOT clean (the C++ engine would replay a truncated history); the preflight refuses a
 * non-empty topic, so the operator must delete and recreate it before re-running.
 */
@Service
@ConditionalOnProperty(prefix = "replay", name = "enabled", havingValue = "true")
public class ReplayService {
    private static final Logger log = LoggerFactory.getLogger(ReplayService.class);
    private static final int PROGRESS_EVERY = 50_000;

    private final ReplayProperties props;
    private final EventSender sender;
    private final TopicInspector inspector;
    private final TransactionEventFactory factory;
    private final LongSupplier nanoTime;
    private final ReplayPacer.Sleeper sleeper;

    @Autowired
    public ReplayService(ReplayProperties props, EventSender sender, TopicInspector inspector, Clock clock) {
        this(props, sender, inspector, new TransactionEventFactory(clock, () -> UUID.randomUUID().toString()));
    }

    ReplayService(ReplayProperties props, EventSender sender, TopicInspector inspector,
                  TransactionEventFactory factory) {
        this(props, sender, inspector, factory, System::nanoTime, TimeUnit.NANOSECONDS::sleep);
    }

    ReplayService(ReplayProperties props, EventSender sender, TopicInspector inspector,
                  TransactionEventFactory factory, LongSupplier nanoTime, ReplayPacer.Sleeper sleeper) {
        this.props = props;
        this.sender = sender;
        this.inspector = inspector;
        this.factory = factory;
        this.nanoTime = nanoTime;
        this.sleeper = sleeper;
    }

    public ReplayResult run() {
        props.validate();
        Path txCsv = Path.of(props.transactionCsv());
        Path idCsv = Path.of(props.identityCsv());
        for (Path p : new Path[] {txCsv, idCsv}) {
            if (!Files.isRegularFile(p)) {
                throw new ReplayException("CSV not found: " + p.toAbsolutePath() + " (replay paths are relative to the working directory)");
            }
        }

        Set<String> identityIds = IdentityIdLoader.load(idCsv);
        log.info("Loaded {} distinct TransactionIDs from {}", identityIds.size(), idCsv);

        TransactionCsvReader.ReadResult read =
                TransactionCsvReader.read(txCsv, identityIds, props.minTransactionDt(), props.maxTransactionDt());
        log.info("Read {} records: {} in window, {} outside [{}, {}], {} invalid",
                read.totalRecords(), read.rows().size(), read.outsideWindow(), props.minTransactionDt(),
                props.maxTransactionDt(), read.errorCount());
        if (read.errorCount() > 0) {
            StringBuilder sb = new StringBuilder("Refusing to publish: ").append(read.errorCount())
                    .append(" invalid in-window row(s). First ").append(read.errors().size()).append(":");
            for (TransactionCsvReader.RowError e : read.errors()) {
                sb.append("\n  record ").append(e.recordNumber()).append(" (TransactionID ").append(e.transactionId())
                        .append("): ").append(e.message());
            }
            throw new ReplayException(sb.toString());
        }

        ReplayPlan plan = ReplayPlanner.plan(read.rows(), props.expectedRowCount());
        log.info("Plan: {} rows, TransactionDT {}..{}, csv already chronological={}, rows tied with previous dt={}, "
                        + "identity_metadata_present=true for {}, nulls={}",
                plan.rows().size(), plan.firstTransactionDt(), plan.lastTransactionDt(),
                plan.csvOrderAlreadyChronological(), plan.rowsSharingTimestampWithPrevious(),
                plan.identityMetadataPresentCount(), plan.nullCounts());

        preflight(inspect(), 0);
        sender.verifyConfiguration();

        if (props.dryRun()) {
            log.info("Dry run: topic preflight passed, nothing published");
            return new ReplayResult(true, plan.rows().size(), 0, plan.firstTransactionDt(), plan.lastTransactionDt(), -1);
        }

        long published = publish(plan);
        TopicState after = inspect();
        if (after.endOffset() != published) {
            throw new ReplayException("Published " + published + " acknowledged records but topic end offset is "
                    + after.endOffset() + "; the log is not what was intended. Delete and recreate the topic.");
        }
        log.info("Published {} events to {} (end offset {})", published, props.topic(), after.endOffset());
        return new ReplayResult(false, plan.rows().size(), published, plan.firstTransactionDt(),
                plan.lastTransactionDt(), after.endOffset());
    }

    private TopicState inspect() {
        try {
            return inspector.inspect(props.topic());
        } catch (RuntimeException e) {
            throw new ReplayException("Cannot inspect topic '" + props.topic() + "': " + e.getMessage()
                    + " (does it exist? create it with 1 partition and retention.ms=-1 first)", e);
        }
    }

    /** The topic must be exactly what contract section 5.1 requires and must be empty. */
    static void preflight(TopicState s, long expectedEndOffset) {
        if (s.partitionCount() != 1) {
            throw new ReplayException("Topic has " + s.partitionCount() + " partitions; contract 5.1/5.3 require exactly 1");
        }
        if (!"-1".equals(s.retentionMs())) {
            throw new ReplayException("Topic retention.ms is " + s.retentionMs() + "; contract 5.1 requires -1");
        }
        if (!"-1".equals(s.retentionBytes())) {
            throw new ReplayException("Topic retention.bytes is " + s.retentionBytes()
                    + "; size-based deletion would truncate the replay log, expected -1");
        }
        if (s.endOffset() != expectedEndOffset) {
            throw new ReplayException("Topic is not empty (end offset " + s.endOffset() + "). Replay refuses to append: "
                    + "delete and recreate the topic so the log is exactly one chronological replay.");
        }
    }

    private long publish(ReplayPlan plan) {
        Deque<Pending> inFlight = new ArrayDeque<>();
        long nextExpectedOffset = 0;
        long sent = 0;
        ReplayPacer pacer = new ReplayPacer(props.ratePerSecond(), nanoTime, sleeper);
        for (TransactionRow row : plan.rows()) {
            pacer.awaitDue(sent);   // before create(): the wait must not count in event_published_at_utc latency
            TransactionEvent event = factory.create(row);
            CompletableFuture<EventSender.SendAck> f = sender.send(props.topic(), event.transactionId(), EventJson.toJson(event));
            inFlight.addLast(new Pending(row, f));
            sent++;
            while (inFlight.size() >= props.maxInFlight()) {
                nextExpectedOffset = await(inFlight.pollFirst(), nextExpectedOffset);
            }
            if (sent % PROGRESS_EVERY == 0) log.info("Sent {} / {}", sent, plan.rows().size());
        }
        pacer.logSummary(log);
        sender.flush();
        while (!inFlight.isEmpty()) {
            nextExpectedOffset = await(inFlight.pollFirst(), nextExpectedOffset);
        }
        return nextExpectedOffset;
    }

    /** Awaits one ack and checks it landed at the next contiguous offset of partition 0. */
    private long await(Pending p, long expectedOffset) {
        EventSender.SendAck ack;
        try {
            ack = p.future().get(props.publishTimeoutSeconds(), TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new ReplayException("Interrupted while publishing TransactionID " + p.row().transactionId(), e);
        } catch (ExecutionException | TimeoutException e) {
            Throwable c = e instanceof ExecutionException && e.getCause() != null ? e.getCause() : e;
            throw new ReplayException("Publish failed at TransactionID " + p.row().transactionId() + " (TransactionDT "
                    + p.row().transactionDt() + ", expected offset " + expectedOffset + "): " + c
                    + ". Acknowledged so far: " + expectedOffset + ". The topic now holds a partial log: delete and recreate it.", c);
        }
        if (ack.partition() != 0 || ack.offset() != expectedOffset) {
            throw new ReplayException("Unexpected ack for TransactionID " + p.row().transactionId() + ": partition "
                    + ack.partition() + " offset " + ack.offset() + ", expected partition 0 offset " + expectedOffset);
        }
        return expectedOffset + 1;
    }

    private record Pending(TransactionRow row, CompletableFuture<EventSender.SendAck> future) {}
}
