package com.eda.orchestrated;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class HttpParticipantsTest {

    record Seen(String path, String key, Map<String, Object> body) {}

    private final List<Seen> seen = new CopyOnWriteArrayList<>();
    private HttpServer server;
    private int status = 200;
    private String answer = "{\"reserved\": 2}";

    @BeforeEach
    void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/", exchange -> {
            Map<String, Object> body = new ObjectMapper().readValue(exchange.getRequestBody(), new TypeReference<Map<String, Object>>() {});
            seen.add(new Seen(exchange.getRequestURI().getPath(), exchange.getRequestHeaders().getFirst("Idempotency-Key"), body));
            var bytes = answer.getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(status, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
    }

    @AfterEach
    void stop() {
        server.stop(0);
    }

    private Participants participants() {
        return new HttpParticipants(
                Map.of("inventory", "http://127.0.0.1:" + server.getAddress().getPort() + "/inventory/"), Duration.ofSeconds(5));
    }

    private static StepCall call(Map<String, Object> results) {
        return new StepCall("inventory", "checkout-1", "checkout", "inventory", Map.of("sku", "pen"), results);
    }

    @Test
    void doesAStepWithTheContractsBodyAndKeyAndAnswersItsResult() {
        var result = participants().step(call(Map.of()));

        assertThat(result).isEqualTo(Map.of("reserved", 2));
        assertThat(seen).singleElement().satisfies(request -> {
            assertThat(request.path()).isEqualTo("/inventory/choreography/steps/inventory");
            assertThat(request.key()).isEqualTo("checkout-1:inventory:1");
            assertThat(request.body()).containsEntry("correlationId", "checkout-1").containsEntry("flowName", "checkout")
                    .containsEntry("step", "inventory").containsEntry("visit", 1)
                    .containsEntry("input", Map.of("sku", "pen")).containsEntry("results", Map.of());
        });
    }

    @Test
    void aRefusalFailsWithoutRetryingAndAnyOtherAnswerIsUncertain() {
        status = 422;
        assertThatThrownBy(() -> participants().step(call(Map.of()))).isInstanceOfSatisfying(ApplicationFailure.class,
                failure -> {
                    assertThat(failure.getType()).isEqualTo(Participants.REFUSED);
                    assertThat(failure.isNonRetryable()).isTrue();
                });
        status = 503;
        assertThatThrownBy(() -> participants().step(call(Map.of()))).isInstanceOfSatisfying(ApplicationFailure.class,
                failure -> {
                    assertThat(failure.getType()).isEqualTo("Uncertain");
                    assertThat(failure.isNonRetryable()).isFalse();
                });
    }

    @Test
    void undoesWithTheStepsKeyAndItsAnswer() {
        answer = "{}";

        participants().undo(call(Map.of("reserved", 2)));

        assertThat(seen).singleElement().satisfies(request -> {
            assertThat(request.path()).isEqualTo("/inventory/choreography/undo/inventory");
            assertThat(request.key()).isEqualTo("checkout-1:inventory:1");
            assertThat(request.body()).containsEntry("result", Map.of("reserved", 2));
        });
    }
}
