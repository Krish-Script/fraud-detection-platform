package com.frauddetection.gateway.replay;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

/**
 * Controlled trigger: runs the replay once at startup, and only when {@code replay.enabled=true}.
 * Any {@link ReplayException} propagates, so the process exits non-zero.
 */
@Component
@ConditionalOnProperty(prefix = "replay", name = "enabled", havingValue = "true")
class ReplayRunner implements CommandLineRunner {
    private static final Logger log = LoggerFactory.getLogger(ReplayRunner.class);
    private final ReplayService service;

    ReplayRunner(ReplayService service) {
        this.service = service;
    }

    @Override
    public void run(String... args) {
        ReplayResult r = service.run();
        log.info("Replay finished: {}", r);
    }
}
