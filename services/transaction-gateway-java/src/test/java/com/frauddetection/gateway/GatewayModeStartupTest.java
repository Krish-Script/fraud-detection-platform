package com.frauddetection.gateway;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.mongodb.client.MongoClient;
import org.junit.jupiter.api.Test;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;

class GatewayModeStartupTest {

    @Test
    void bothModesDisabledIsACleanNoOpWithoutAMongoClient() {
        ConfigurableApplicationContext context = SpringApplication.run(GatewayApplication.class,
                "--replay.enabled=false", "--scoring.enabled=false");
        assertEquals(0, context.getBeanNamesForType(MongoClient.class).length);
        assertEquals(0, SpringApplication.exit(context));
    }

    @Test
    void bothModesEnabledFailsStartup() {
        Exception e = assertThrows(Exception.class, () -> SpringApplication.run(GatewayApplication.class,
                "--replay.enabled=true", "--scoring.enabled=true", "--scoring.topic=unused",
                "--scoring.group-id=unused", "--scoring.mongo.uri=mongodb://127.0.0.1:1",
                "--scoring.mongo.database=unused"));
        Throwable root = e;
        while (root.getCause() != null) root = root.getCause();
        assertTrue(root.getMessage().contains("cannot both be true"), root.toString());
    }
}
