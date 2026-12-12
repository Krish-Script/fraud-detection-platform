package com.frauddetection.gateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class GatewayApplication {
    public static void main(String[] args) {
        // exit() closes the context (and the producer) and propagates a failing runner as a non-zero exit code.
        System.exit(SpringApplication.exit(SpringApplication.run(GatewayApplication.class, args)));
    }
}
