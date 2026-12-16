package com.eda.orchestrated;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.temporal.api.enums.v1.WorkflowExecutionStatus;
import io.temporal.client.WorkflowClient;
import io.temporal.client.WorkflowFailedException;
import io.temporal.client.WorkflowNotFoundException;
import io.temporal.client.WorkflowOptions;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.regex.Pattern;

/**
 * The calls the engine's benchmark uses, so the same script drives either system:
 * <ul>
 *   <li>{@code POST /api/flows/{flow}/runs} starts a run with the body as input;</li>
 *   <li>{@code GET /api/runs/{id}} answers RUNNING, then how it ended;</li>
 *   <li>{@code PUT /api/flows/{flow}} accepts a known flow and does nothing: here flows are code.</li>
 * </ul>
 */
public final class Api {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final Pattern START = Pattern.compile("/api/flows/([A-Za-z0-9._-]+)/runs");
    private static final Pattern FLOW = Pattern.compile("/api/flows/([A-Za-z0-9._-]+)");
    private static final Pattern RUN = Pattern.compile("/api/runs/([A-Za-z0-9._-]+)");

    private final WorkflowClient client;

    public Api(WorkflowClient client) {
        this.client = client;
    }

    public HttpServer serve(int port) throws IOException {
        var server = HttpServer.create(new InetSocketAddress(port), 200);
        server.createContext("/api/", this::handle);
        server.setExecutor(Executors.newFixedThreadPool(32));
        server.start();
        return server;
    }

    static boolean known(String flow) {
        return flow.equals("checkout") || flow.matches("chain-\\d+");
    }

    private void handle(HttpExchange exchange) throws IOException {
        try (exchange) {
            var path = exchange.getRequestURI().getPath();
            var method = exchange.getRequestMethod();
            var start = START.matcher(path);
            var flow = FLOW.matcher(path);
            var run = RUN.matcher(path);
            if (method.equals("POST") && start.matches()) {
                start(exchange, start.group(1));
            } else if (method.equals("PUT") && flow.matches()) {
                exchange.getRequestBody().readAllBytes();
                reply(exchange, known(flow.group(1)) ? 204 : 404, null);
            } else if (method.equals("GET") && run.matches()) {
                status(exchange, run.group(1));
            } else {
                reply(exchange, 404, Map.of("error", "no such call"));
            }
        } catch (RuntimeException e) {
            reply(exchange, 500, Map.of("error", String.valueOf(e.getMessage())));
        }
    }

    private void start(HttpExchange exchange, String flow) throws IOException {
        var body = exchange.getRequestBody().readAllBytes();
        if (!known(flow)) {
            reply(exchange, 404, Map.of("error", "there is no flow named " + flow));
            return;
        }
        Map<String, Object> input = body.length == 0 ? Map.of() : JSON.readValue(body, new TypeReference<>() {});
        var id = flow + "-" + UUID.randomUUID();
        var workflow = client.newWorkflowStub(FlowWorkflow.class,
                WorkflowOptions.newBuilder().setTaskQueue(FlowWorkflow.TASK_QUEUE).setWorkflowId(id).build());
        WorkflowClient.start(workflow::run, flow, input);
        reply(exchange, 202, Map.of("correlationId", id));
    }

    private void status(HttpExchange exchange, String id) throws IOException {
        try {
            var run = client.newUntypedWorkflowStub(id);
            if (run.describe().getStatus() == WorkflowExecutionStatus.WORKFLOW_EXECUTION_STATUS_RUNNING) {
                reply(exchange, 200, Map.of("status", "RUNNING"));
                return;
            }
            var outcome = run.getResult(Outcome.class);
            reply(exchange, 200, Map.of("status", outcome.status(), "results", outcome.results()));
        } catch (WorkflowNotFoundException e) {
            reply(exchange, 404, Map.of("error", "there is no run " + id));
        } catch (WorkflowFailedException e) {
            reply(exchange, 200, Map.of("status", "FAILED", "error", String.valueOf(e.getMessage())));
        }
    }

    private static void reply(HttpExchange exchange, int status, Object body) throws IOException {
        if (body == null) {
            exchange.sendResponseHeaders(status, -1);
            return;
        }
        var bytes = JSON.writeValueAsString(body).getBytes(StandardCharsets.UTF_8);
        exchange.getResponseHeaders().set("Content-Type", "application/json");
        exchange.sendResponseHeaders(status, bytes.length);
        exchange.getResponseBody().write(bytes);
    }
}
