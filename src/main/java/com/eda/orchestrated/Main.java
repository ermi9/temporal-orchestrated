package com.eda.orchestrated;

import io.temporal.client.WorkflowClient;
import io.temporal.serviceclient.WorkflowServiceStubs;
import io.temporal.serviceclient.WorkflowServiceStubsOptions;
import io.temporal.worker.WorkerFactory;
import io.temporal.worker.WorkerOptions;
import io.temporal.worker.tuning.PollerBehaviorAutoscaling;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The orchestrator: a Temporal worker that runs the flows, and the API that starts them.
 *
 * <ul>
 *   <li>{@code TEMPORAL_ADDRESS}: the Temporal server (localhost:7233)</li>
 *   <li>{@code SERVICES}: each service's address, as {@code name=url,...}</li>
 *   <li>{@code CALL_TIMEOUT}: how long a service may take to answer, in seconds (10, as the engine)</li>
 *   <li>{@code POLLERS}: {@code autoscaling}, or {@code fixed} for the SDK's five of each kind
 *       (autoscaling)</li>
 *   <li>{@code PORT}: where the API listens (8080)</li>
 *   <li>{@code TIMINGS_FILE}: where the worker appends its timing events; none when unset</li>
 * </ul>
 */
public final class Main {

    private Main() {
    }

    public static void main(String[] args) throws Exception {
        var services = WorkflowServiceStubs.newServiceStubs(WorkflowServiceStubsOptions.newBuilder()
                .setTarget(env("TEMPORAL_ADDRESS", "localhost:7233"))
                .build());
        var client = WorkflowClient.newInstance(services);
        var factory = WorkerFactory.newInstance(client);
        var worker = factory.newWorker(FlowWorkflow.TASK_QUEUE, workerOptions(env("POLLERS", "autoscaling")));
        worker.registerWorkflowImplementationTypes(FlowWorkflowImpl.class);
        worker.registerActivitiesImplementations(new HttpParticipants(
                addresses(env("SERVICES", "")), Duration.ofSeconds(Long.parseLong(env("CALL_TIMEOUT", "10"))),
                Timings.toFile(env("TIMINGS_FILE", ""))));
        factory.start();
        new Api(client).serve(Integer.parseInt(env("PORT", "8080")));
        System.out.println("orchestrator is running");
    }

    /** Temporal recommends letting the number of pollers follow the load for most workers. */
    static WorkerOptions workerOptions(String pollers) {
        return switch (pollers) {
            case "autoscaling" -> WorkerOptions.newBuilder()
                    .setWorkflowTaskPollersBehavior(new PollerBehaviorAutoscaling())
                    .setActivityTaskPollersBehavior(new PollerBehaviorAutoscaling())
                    .build();
            case "fixed" -> WorkerOptions.getDefaultInstance();
            default -> throw new IllegalArgumentException("POLLERS is autoscaling or fixed, not " + pollers);
        };
    }

    static Map<String, String> addresses(String spec) {
        var addresses = new LinkedHashMap<String, String>();
        for (var entry : spec.split(",")) {
            var parts = entry.strip().split("=", 2);
            if (parts.length == 2) {
                addresses.put(parts[0].strip(), parts[1].strip());
            }
        }
        return addresses;
    }

    private static String env(String name, String otherwise) {
        var value = System.getenv(name);
        return value == null || value.isBlank() ? otherwise : value;
    }
}
