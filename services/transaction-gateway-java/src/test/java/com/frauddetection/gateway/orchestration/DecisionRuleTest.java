package com.frauddetection.gateway.orchestration;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class DecisionRuleTest {
    @Test
    void flagsAtAndAboveTheThresholdAndPassesBelow() {
        DecisionRule rule = new DecisionRule("r", 0.5);
        assertEquals("PASS", rule.apply(Math.nextDown(0.5)).outcome());
        assertEquals("FLAG", rule.apply(0.5).outcome());
        assertEquals("FLAG", rule.apply(Math.nextUp(0.5)).outcome());
    }
}
