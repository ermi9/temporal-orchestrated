package com.eda.orchestrated;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Calls the services over the participant contract, as the choreography engine does. What an
 * answer to a step means:
 * <ul>
 *   <li>2xx: done, and the body is the result;</li>
 *   <li>422: refused, nothing was committed;</li>
 *   <li>409: this run was already undone, so it must not be done;</li>
 *   <li>anything else, or no answer: unknown. The work may have happened.</li>
 * </ul>
 * A refusal fails without being retried. Everything else is retried by the workflow's retry
 * options, under the same key, so the service does the work once.
 */
public final class HttpParticipants implements Participants {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final TypeReference<Map<String, Object>> OBJECT = new TypeReference<>() {};

    private final Map<String, String> urls;
    private final Duration timeout;
    private final Timings timings;
    private final HttpClient http = HttpClient.newHttpClient();

    /** @param urls each service's base address, such as {@code http://warehouse:9000/inventory} */
    public HttpParticipants(Map<String, String> urls, Duration timeout) {
        this(urls, timeout, Timings.NONE);
    }

    /** @param timings where the worker records picking up, calling and hearing back from a step */
    public HttpParticipants(Map<String, String> urls, Duration timeout, Timings timings) {
        this.urls = Map.copyOf(urls);
        this.timeout = Objects.requireNonNull(timeout, "timeout");
        this.timings = Objects.requireNonNull(timings, "timings");
    }

    @Override
    public Map<String, Object> step(StepCall call) {
        timings.record(call, "PICKED");
        var body = bodyOf(call);
        body.put("visit", 1);
        body.put("results", call.results());
        var response = timed(call, "", () -> post(call, "/choreography/steps/", body));
        if (response.statusCode() == 422 || response.statusCode() == 409) {
            throw ApplicationFailure.newNonRetryableFailure(
                    call.service() + " refused step " + call.step() + ": " + response.body(), REFUSED);
        }
        if (response.statusCode() / 100 != 2) {
            throw ApplicationFailure.newFailure(
                    call.service() + " answered step " + call.step() + " with " + response.statusCode(), "Uncertain");
        }
        if (response.body().isBlank()) {
            return Map.of();
        }
        try {
            var result = JSON.readValue(response.body(), OBJECT);
            return result == null ? Map.of() : result;
        } catch (IOException e) {
            throw ApplicationFailure.newFailure(
                    call.service() + " did step " + call.step() + " but its result is not a JSON object", "Uncertain");
        }
    }

    @Override
    public void undo(StepCall call) {
        var body = bodyOf(call);
        body.put("result", call.results());
        var response = timed(call, "UNDO_", () -> post(call, "/choreography/undo/", body));
        if (response.statusCode() / 100 != 2) {
            throw ApplicationFailure.newFailure(
                    call.service() + " answered undoing " + call.step() + " with " + response.statusCode(), "UndoFailed");
        }
    }

    /** The call, between CALLED and ANSWERED, or THREW when no answer came. */
    private HttpResponse<String> timed(StepCall call, String prefix, java.util.function.Supplier<HttpResponse<String>> post) {
        timings.record(call, prefix + "CALLED");
        try {
            var response = post.get();
            timings.record(call, prefix + "ANSWERED");
            return response;
        } catch (RuntimeException e) {
            timings.record(call, prefix + "THREW");
            throw e;
        }
    }

    private static Map<String, Object> bodyOf(StepCall call) {
        var body = new LinkedHashMap<String, Object>();
        body.put("correlationId", call.run());
        body.put("flowName", call.flow());
        body.put("step", call.step());
        body.put("input", call.input());
        return body;
    }

    private HttpResponse<String> post(StepCall call, String path, Map<String, Object> body) {
        var base = urls.get(call.service());
        if (base == null) {
            throw ApplicationFailure.newNonRetryableFailure("no address is configured for " + call.service(), "Unknown");
        }
        try {
            var request = HttpRequest.newBuilder(URI.create(base.replaceAll("/+$", "") + path + encoded(call.step())))
                    .header("Content-Type", "application/json")
                    .header("Idempotency-Key", call.key())
                    .timeout(timeout)
                    .POST(HttpRequest.BodyPublishers.ofString(JSON.writeValueAsString(body)))
                    .build();
            return http.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw ApplicationFailure.newFailure("no answer from " + call.service() + " for " + call.step() + ": " + e, "Uncertain");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw ApplicationFailure.newFailure("interrupted while waiting for " + call.service(), "Uncertain");
        }
    }

    private static String encoded(String text) {
        return URLEncoder.encode(text, StandardCharsets.UTF_8).replace("+", "%20");
    }
}
