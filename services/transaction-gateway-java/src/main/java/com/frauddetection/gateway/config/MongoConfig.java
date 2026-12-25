package com.frauddetection.gateway.config;

import com.frauddetection.gateway.persistence.mongo.MongoPredictionStore;
import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import java.util.concurrent.TimeUnit;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/** Mongo exists only in scoring mode; Boot's MongoAutoConfiguration is excluded in application.yml. */
@Configuration
@ConditionalOnProperty(prefix = "scoring", name = "enabled", havingValue = "true")
public class MongoConfig {

    @Bean(destroyMethod = "close")
    MongoClient scoringMongoClient(ScoringProperties props) {
        props.validate();
        return MongoClients.create(MongoClientSettings.builder()
                .applyConnectionString(new ConnectionString(props.mongo().uri()))
                .applyToClusterSettings(b -> b.serverSelectionTimeout(10, TimeUnit.SECONDS))
                .applyToSocketSettings(b -> b.connectTimeout(5, TimeUnit.SECONDS).readTimeout(10, TimeUnit.SECONDS))
                .build());
    }

    @Bean
    MongoPredictionStore predictionStore(MongoClient scoringMongoClient, ScoringProperties props) {
        return new MongoPredictionStore(scoringMongoClient.getDatabase(props.mongo().database()));
    }
}
