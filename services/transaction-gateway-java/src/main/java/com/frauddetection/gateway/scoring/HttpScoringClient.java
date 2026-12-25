package com.frauddetection.gateway.scoring;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.BooleanSupplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * {@link ScoringClient} over {@code java.net.http}. HTTP/1.1 is forced: the default client offers an h2c
 * upgrade on clear-text connections, which uvicorn does not support (when tried it warned and answered over
 * HTTP/1.1), so offering it gains nothing.
 */
public final class HttpScoringClient implements ScoringClient {

    /** Test seam for the backoff pause. */
    @FunctionalInterface
    public interface Sleeper {
        void sleep(Duration d) throws InterruptedException;
    }

    private static final Logger log = LoggerFactory.getLogger(HttpScoringClient.class);
    private static final ObjectMapper MAPPER = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    private final HttpClient http;
    private final URI scoreUri;
    private final URI healthUri;
    private final Duration requestTimeout;
    private final List<Duration> backoff;
    private final Sleeper sleeper;
    private final BooleanSupplier stopRequested;
    private final Runnable onRetry;

    public HttpScoringClient(URI baseUrl, Duration connectTimeout, Duration requestTimeout,
                             List<Duration> backoff, Sleeper sleeper, BooleanSupplier stopRequested,
                             Runnable onRetry) {
        this.http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .proxy(HttpClient.Builder.NO_PROXY)
                .connectTimeout(connectTimeout)
                .build();
        this.scoreUri = baseUrl.resolve("/v1/score");
        this.healthUri = baseUrl.resolve("/health");
        this.requestTimeout = requestTimeout;
        this.backoff = List.copyOf(backoff);
        this.sleeper = sleeper;
        this.stopRequested = stopRequested;
        this.onRetry = onRetry;
    }

    @Override
    public ModelPins health() {
        try {
            HttpResponse<byte[]> r = exchange(HttpRequest.newBuilder(healthUri).timeout(requestTimeout).GET().build());
            if (r.statusCode() != 200) throw new IllegalStateException("GET /health returned " + r.statusCode());
            JsonNode n = MAPPER.readTree(r.body());
            return new ModelPins(text(n, "model_id"), text(n, "model_sha256"), text(n, "feature_contract_version"),
                    text(n, "frequency_table_version"), text(n, "frequency_table_sha256"),
                    text(n, "scoring_schema_version"));
        } catch (IOException e) {
            throw new IllegalStateException("GET /health failed: " + e.getMessage(), e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("interrupted during GET /health", e);
        }
    }

    @Override
    public ScoreResult score(byte[] rawValue) {
        HttpRequest request = HttpRequest.newBuilder(scoreUri)
                .timeout(requestTimeout)
                .POST(HttpRequest.BodyPublishers.ofByteArray(rawValue))
                .build();
        String last = "no attempt made";
        for (int attempt = 0; attempt <= backoff.size(); attempt++) {
            if (stopRequested.getAsBoolean()) return new ScoreResult.Unavailable("shutdown requested");
            try {
                if (attempt > 0) {
                    onRetry.run();
                    sleeper.sleep(backoff.get(attempt - 1));
                }
                HttpResponse<byte[]> r = exchange(request);
                if (r.statusCode() < 500 || r.statusCode() > 599) return interpret(r.statusCode(), r.body());
                last = "HTTP " + r.statusCode();
            } catch (IOException e) {
                last = e.toString();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return new ScoreResult.Unavailable("interrupted");
            }
            log.warn("scoring attempt {}/{} failed: {}", attempt + 1, backoff.size() + 1, last);
        }
        return new ScoreResult.Unavailable(last);
    }

    /** HttpRequest.timeout only covers the wait for headers, so bound the whole exchange too. */
    private HttpResponse<byte[]> exchange(HttpRequest request) throws IOException, InterruptedException {
        CompletableFuture<HttpResponse<byte[]>> f = http.sendAsync(request, HttpResponse.BodyHandlers.ofByteArray());
        try {
            return f.get(requestTimeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            f.cancel(true);
            throw new IOException("timed out after " + requestTimeout);
        } catch (ExecutionException e) {
            throw new IOException(String.valueOf(e.getCause()), e.getCause());
        }
    }

    static ScoreResult interpret(int status, byte[] body) {
        String shown = new String(body, 0, Math.min(body.length, 500), StandardCharsets.UTF_8);
        try {
            if (status == 200) {
                JsonNode n = MAPPER.readTree(body);
                JsonNode p = n.get("fraud_probability");
                if (p == null || !p.isFloatingPointNumber()) {
                    return new ScoreResult.Violation("fraud_probability is not a JSON float: " + shown);
                }
                double prob = p.doubleValue();
                if (!(prob >= 0.0 && prob <= 1.0)) {
                    return new ScoreResult.Violation("fraud_probability outside [0, 1]: " + shown);
                }
                return new ScoreResult.Scored(text(n, "transaction_id"), prob, text(n, "model_id"),
                        text(n, "model_sha256"), text(n, "feature_contract_version"),
                        text(n, "frequency_table_version"), text(n, "scoring_schema_version"));
            }
            if (status == 422 || status == 409) {
                // Only the service's own error bodies count; a stray 422 must not cause a skip.
                JsonNode n = MAPPER.readTree(body);
                String expected = status == 422 ? "invalid_request" : "version_mismatch";
                if (!expected.equals(text(n, "error"))) {
                    return new ScoreResult.Violation("HTTP " + status + " without error=" + expected + ": " + shown);
                }
                String detail = n.path("detail").asText("");
                return status == 422 ? new ScoreResult.Invalid(detail) : new ScoreResult.VersionMismatch(detail);
            }
            return new ScoreResult.Violation("unexpected HTTP " + status + ": " + shown);
        } catch (IOException | IllegalStateException e) {
            return new ScoreResult.Violation("unreadable HTTP " + status + " body (" + e.getMessage() + "): " + shown);
        }
    }

    private static String text(JsonNode n, String field) {
        JsonNode v = n == null ? null : n.get(field);
        if (v == null || !v.isTextual() || v.textValue().isEmpty()) {
            throw new IllegalStateException("field " + field + " is missing or not a non-empty string");
        }
        return v.textValue();
    }
}
