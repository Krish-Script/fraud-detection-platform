package com.frauddetection.gateway.config;

import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

/** Replay (one-shot producer) and scoring (consumer) never run in the same process. */
@Configuration
public class RunModeGuard {
    public RunModeGuard(Environment env) {
        if (env.getProperty("replay.enabled", Boolean.class, false)
                && env.getProperty("scoring.enabled", Boolean.class, false)) {
            throw new IllegalStateException("replay.enabled and scoring.enabled cannot both be true");
        }
    }
}
