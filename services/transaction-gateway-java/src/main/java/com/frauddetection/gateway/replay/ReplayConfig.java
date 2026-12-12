package com.frauddetection.gateway.replay;

import java.time.Clock;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
@ConditionalOnProperty(prefix = "replay", name = "enabled", havingValue = "true")
class ReplayConfig {
    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }
}
