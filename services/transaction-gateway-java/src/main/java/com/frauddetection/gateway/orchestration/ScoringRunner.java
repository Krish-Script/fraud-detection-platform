package com.frauddetection.gateway.orchestration;

import com.frauddetection.gateway.config.ScoringProperties;
import com.frauddetection.gateway.kafka.consumer.KafkaRecordSource;
import com.frauddetection.gateway.kafka.consumer.RecordSource;
import com.frauddetection.gateway.kafka.consumer.ScoringLoop;
import com.frauddetection.gateway.persistence.mongo.MongoPredictionStore;
import com.frauddetection.gateway.scoring.HttpScoringClient;
import com.frauddetection.gateway.scoring.ModelPins;
import com.frauddetection.gateway.timing.StageTiming;
import jakarta.annotation.PreDestroy;
import java.time.Clock;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.ExitCodeGenerator;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/** Scoring mode: preflight, then consume on the main thread until a limit, a stop condition or Ctrl+C. */
@Component
@ConditionalOnProperty(prefix = "scoring", name = "enabled", havingValue = "true")
class ScoringRunner implements CommandLineRunner, ExitCodeGenerator {
    private static final Logger log = LoggerFactory.getLogger(ScoringRunner.class);

    private final ScoringProperties props;
    private final MongoPredictionStore store;
    private final String bootstrapServers;
    private final String timingFile;
    private final AtomicBoolean stopRequested = new AtomicBoolean();
    private final CountDownLatch finished = new CountDownLatch(1);
    private volatile boolean started;
    private volatile RecordSource source;
    private volatile int exitCode;

    ScoringRunner(ScoringProperties props, MongoPredictionStore store,
                  @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
                  @Value("${scoring.timing-file:}") String timingFile) {
        this.props = props;
        this.store = store;
        this.bootstrapServers = bootstrapServers;
        this.timingFile = timingFile;
    }

    @Override
    public void run(String... args) {
        started = true;
        try {
            ScoringCounters counters = new ScoringCounters();
            HttpScoringClient client = new HttpScoringClient(props.baseUrl(), props.connectTimeout(),
                    props.requestTimeout(), props.retryBackoff(), d -> Thread.sleep(d.toMillis()),
                    stopRequested::get, () -> counters.retries++);
            ModelPins expected = props.expected().toPins();
            ModelPins actual = client.health();
            if (!expected.equals(actual)) {
                throw new IllegalStateException("/health provenance " + actual + " differs from expected " + expected);
            }
            store.ping();
            DecisionRule rule = new DecisionRule(props.decision().ruleId(), props.decision().threshold());
            log.warn("decision rule {} threshold={} is {}", rule.ruleId(), rule.threshold(), DecisionRule.STATUS);
            // With no scoring.timing-file, every wrap() returns its argument and nothing is measured.
            try (StageTiming timing = StageTiming.open(timingFile)) {
                ScoringOrchestrator orchestrator = new ScoringOrchestrator(timing.wrap(store), timing.wrap(client),
                        actual, rule, props.maxConsecutive422(), Clock.systemUTC(), counters);
                try (RecordSource s = timing.wrap(
                        new KafkaRecordSource(bootstrapServers, props.groupId(), props.topic()))) {
                    source = s;
                    exitCode = new ScoringLoop(s, orchestrator, counters, props.stopAfterRecords(), stopRequested).run();
                }
            }
        } catch (RuntimeException e) {
            exitCode = StopReason.PREFLIGHT_FAILED.exitCode();
            log.error("STOP {}: {}", StopReason.PREFLIGHT_FAILED, e.getMessage(), e);
        } finally {
            source = null;
            finished.countDown();
        }
    }

    @PreDestroy
    void shutdown() throws InterruptedException {
        stopRequested.set(true);
        RecordSource s = source;
        if (s != null) s.wakeup();
        if (started) finished.await(40, TimeUnit.SECONDS);
    }

    @Override
    public int getExitCode() {
        return exitCode;
    }
}
