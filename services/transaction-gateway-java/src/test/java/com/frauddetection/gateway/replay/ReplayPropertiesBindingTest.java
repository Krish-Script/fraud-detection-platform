package com.frauddetection.gateway.replay;

import static org.junit.jupiter.api.Assertions.*;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

class ReplayPropertiesBindingTest {
    private static ReplayProperties bind(String rate) {
        Map<String, String> source = new HashMap<>();
        source.put("replay.topic", "t");
        if (rate != null) source.put("replay.rate-per-second", rate);
        return new Binder(new MapConfigurationPropertySource(source)).bind("replay", ReplayProperties.class).get();
    }

    @Test void rateDefaultsToUnpaced() {
        assertEquals(0.0, bind(null).ratePerSecond());
    }

    @Test void rateBindsFromTheKebabCaseKey() {
        assertEquals(250.5, bind("250.5").ratePerSecond());
    }

    /** Spring converts these spellings to a double, so validate() is what has to reject them. */
    @Test void nonFiniteSpellingsReachValidation() {
        assertTrue(Double.isNaN(bind("NaN").ratePerSecond()));
        assertTrue(Double.isInfinite(bind("Infinity").ratePerSecond()));
    }
}
