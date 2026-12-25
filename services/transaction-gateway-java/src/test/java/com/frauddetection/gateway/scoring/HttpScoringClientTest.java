package com.frauddetection.gateway.scoring;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class HttpScoringClientTest {

    private record Reply(int status, String body) {}

    private static final String OK = "{\"transaction_id\":\"1\",\"fraud_probability\":0.5,\"model_id\":\"m\","
            + "\"model_sha256\":\"s\",\"feature_contract_version\":\"1.8\",\"frequency_table_version\":\"f\","
            + "\"scoring_schema_version\":\"1.0.0\"}";

    private final Deque<Reply> replies = new ArrayDeque<>();
    private final List<byte[]> received = new ArrayList<>();
    private final List<Duration> slept = new ArrayList<>();
    private int retries;
    private HttpServer server;

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            received.add(exchange.getRequestBody().readAllBytes());
            Reply r = replies.size() > 1 ? replies.poll() : replies.peek();
            byte[] b = r.body().getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(r.status(), b.length);
            exchange.getResponseBody().write(b);
            exchange.close();
        });
        server.start();
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    private HttpScoringClient client(int port, Duration timeout) {
        return new HttpScoringClient(URI.create("http://127.0.0.1:" + port), Duration.ofSeconds(2), timeout,
                List.of(Duration.ofMillis(1), Duration.ofMillis(2), Duration.ofMillis(4)),
                slept::add, () -> false, () -> retries++);
    }

    private ScoreResult call(byte[] body, Reply... r) {
        replies.addAll(List.of(r));
        return client(server.getAddress().getPort(), Duration.ofSeconds(5)).score(body);
    }

    private static final byte[] BODY = "{ \"raw\" : 1.50 }\n".getBytes(StandardCharsets.UTF_8);

    @Test
    void forwardsBytesUnchanged() {
        assertInstanceOf(ScoreResult.Scored.class, call(BODY, new Reply(200, OK)));
        assertArrayEquals(BODY, received.get(0));
    }

    @Test
    void retries5xxThenSucceedsWithTheSameBytes() {
        assertInstanceOf(ScoreResult.Scored.class,
                call(BODY, new Reply(500, ""), new Reply(503, ""), new Reply(200, OK)));
        assertEquals(3, received.size());
        assertArrayEquals(BODY, received.get(2));
        assertEquals(2, retries);
        assertEquals(List.of(Duration.ofMillis(1), Duration.ofMillis(2)), slept);
    }

    @Test
    void givesUpAfterFourAttempts() {
        assertInstanceOf(ScoreResult.Unavailable.class, call(BODY, new Reply(500, "")));
        assertEquals(4, received.size());
    }

    @Test
    void connectionRefusedAndTimeoutAreUnavailable() throws IOException {
        int port;
        try (ServerSocket s = new ServerSocket(0)) {
            port = s.getLocalPort();
        }
        assertInstanceOf(ScoreResult.Unavailable.class, client(port, Duration.ofSeconds(2)).score(BODY));
        try (ServerSocket silent = new ServerSocket(0)) { // accepts into the backlog, never answers
            assertInstanceOf(ScoreResult.Unavailable.class,
                    client(silent.getLocalPort(), Duration.ofMillis(200)).score(BODY));
        }
    }

    @Test
    void statusMappingWithoutRetry() {
        assertInstanceOf(ScoreResult.Invalid.class,
                call(BODY, new Reply(422, "{\"error\":\"invalid_request\",\"detail\":\"d\"}")));
        replies.clear();
        assertInstanceOf(ScoreResult.VersionMismatch.class,
                call(BODY, new Reply(409, "{\"error\":\"version_mismatch\",\"detail\":\"d\"}")));
        assertEquals(2, received.size());
    }

    @Test
    void anythingElseIsAViolationNeverASkip() {
        for (Reply r : new Reply[] {
                new Reply(404, "{}"), new Reply(400, ""), new Reply(201, OK), new Reply(302, ""),
                new Reply(422, "{\"detail\":[]}"), new Reply(422, "<html>"), new Reply(409, "{}"),
                new Reply(200, ""), new Reply(200, "[]"), new Reply(200, OK + "{}"),
                new Reply(200, OK.replace("\"model_id\":\"m\",", "")),
                new Reply(200, OK.replace("0.5", "1")), new Reply(200, OK.replace("0.5", "1.5")),
                new Reply(200, OK.replace("0.5", "\"0.5\"")),
                new Reply(200, OK.replace("\"model_id\"", "\"model_id\":\"x\",\"model_id\""))}) {
            replies.clear();
            ScoreResult result = call(BODY, r);
            assertInstanceOf(ScoreResult.Violation.class, result, r.toString());
        }
    }

    @Test
    void healthRequiresEveryProvenanceField() {
        String health = "{\"status\":\"ok\",\"model_id\":\"m\",\"model_sha256\":\"s\","
                + "\"feature_contract_version\":\"1.8\",\"frequency_table_version\":\"f\","
                + "\"frequency_table_sha256\":\"t\",\"scoring_schema_version\":\"1.0.0\"}";
        replies.add(new Reply(200, health));
        HttpScoringClient c = client(server.getAddress().getPort(), Duration.ofSeconds(5));
        assertEquals(new ModelPins("m", "s", "1.8", "f", "t", "1.0.0"), c.health());
        replies.clear();
        replies.add(new Reply(200, health.replace("\"t\"", "null")));
        assertThrows(IllegalStateException.class, c::health);
    }
}
