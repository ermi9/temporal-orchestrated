package com.eda.orchestrated;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.temporal.testing.TestWorkflowEnvironment;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** The API answers the three calls the engine's benchmark script makes. */
class ApiTest {

    private final HttpClient http = HttpClient.newHttpClient();
    private TestWorkflowEnvironment environment;
    private HttpServer server;
    private String base;

    @BeforeEach
    void start() throws Exception {
        environment = TestWorkflowEnvironment.newInstance();
        var worker = environment.newWorker(FlowWorkflow.TASK_QUEUE);
        worker.registerWorkflowImplementationTypes(FlowWorkflowImpl.class);
        worker.registerActivitiesImplementations(new FlowWorkflowTest.FakeServices());
        environment.start();
        server = new Api(environment.getWorkflowClient()).serve(0);
        base = "http://127.0.0.1:" + server.getAddress().getPort();
    }

    @AfterEach
    void stop() {
        server.stop(0);
        environment.close();
    }

    private HttpResponse<String> call(String method, String path, String body) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create(base + path))
                .method(method, HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }

    @Test
    void startsARunAndReportsHowItEnded() throws Exception {
        var started = call("POST", "/api/flows/chain-5/runs", "{\"sku\": \"pen\"}");
        assertThat(started.statusCode()).isEqualTo(202);
        var run = (String) new ObjectMapper().readValue(started.body(), Map.class).get("correlationId");
        assertThat(run).startsWith("chain-5-");

        String status = "RUNNING";
        for (int i = 0; i < 100 && status.equals("RUNNING"); i++) {
            Thread.sleep(50);
            status = (String) new ObjectMapper().readValue(call("GET", "/api/runs/" + run, "").body(), Map.class).get("status");
        }
        assertThat(status).isEqualTo("COMPLETED");
    }

    @Test
    void acceptsAKnownFlowAndRefusesAnUnknownOne() throws Exception {
        assertThat(call("PUT", "/api/flows/checkout", "<bpmn/>").statusCode()).isEqualTo(204);
        assertThat(call("PUT", "/api/flows/nope", "<bpmn/>").statusCode()).isEqualTo(404);
        assertThat(call("POST", "/api/flows/nope/runs", "{}").statusCode()).isEqualTo(404);
    }
}
