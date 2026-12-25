package com.frauddetection.gateway.scoring;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

/**
 * first5_bits and last5_bits of experiments/ledger/m7-serving-parity-r01.json, spelled as the decimal
 * tokens Python's json.dumps produces for those doubles. Java must parse each back to the same bits.
 */
class GoldenScoreResponseTest {

    private static final String[][] GOLDEN = {
        {"0.015907723616668087", "3f904a1d42bfe4cf"},
        {"0.006162200288805311", "3f793d890b639df6"},
        {"0.011086032743656516", "3f86b446209c724d"},
        {"0.02480368791350617", "3f99662351a2821e"},
        {"0.006546498963145964", "3f7ad0806f333d80"},
        {"0.013976205412630387", "3f8c9f8e895afbdc"},
        {"0.026882903293200925", "3f9b873119dd0231"},
        {"0.004989497711653815", "3f746fde17eb9a10"},
        {"0.007644780811449524", "3f7f5022391fcd32"},
        {"0.005334916351682773", "3f75da10b41e334d"},
    };

    @Test
    void tenReferenceProbabilitiesParseBitExactly() {
        for (String[] g : GOLDEN) {
            String body = "{\"transaction_id\":\"3282270\",\"fraud_probability\":" + g[0]
                    + ",\"model_id\":\"m\",\"model_sha256\":\"s\",\"feature_contract_version\":\"1.8\","
                    + "\"frequency_table_version\":\"f\",\"scoring_schema_version\":\"1.0.0\"}";
            ScoreResult r = HttpScoringClient.interpret(200, body.getBytes(StandardCharsets.UTF_8));
            double p = assertInstanceOf(ScoreResult.Scored.class, r).fraudProbability();
            assertEquals(Long.parseUnsignedLong(g[1], 16), Double.doubleToRawLongBits(p), g[0]);
        }
    }
}
