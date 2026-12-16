package com.eda.orchestrated;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.temporal.client.WorkflowOptions;
import io.temporal.testing.TestWorkflowEnvironment;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class ExportTimingsTest {

    private final FlowWorkflowTest.FakeServices services = new FlowWorkflowTest.FakeServices();
    private TestWorkflowEnvironment environment;

    @BeforeEach
    void start() {
        environment = TestWorkflowEnvironment.newInstance();
        var worker = environment.newWorker(FlowWorkflow.TASK_QUEUE);
        worker.registerWorkflowImplementationTypes(FlowWorkflowImpl.class);
        worker.registerActivitiesImplementations(services);
        environment.start();
    }

    @AfterEach
    void stop() {
        environment.close();
    }

    private List<Map<String, Object>> exported(String flow) {
        var run = flow + "-1";
        environment.getWorkflowClient().newWorkflowStub(FlowWorkflow.class,
                WorkflowOptions.newBuilder().setTaskQueue(FlowWorkflow.TASK_QUEUE).setWorkflowId(run).build())
                .run(flow, Map.of());
        return ExportTimings.linesFor(environment.getWorkflowClient(), run).stream().map(line -> {
            try {
                return new ObjectMapper().readValue(line, new TypeReference<Map<String, Object>>() {});
            } catch (Exception e) {
                throw new IllegalStateException(e);
            }
        }).toList();
    }

    @Test
    void aChainsStepsAreSentByTheStepBeforeAndItsEndIsRecorded() {
        var events = exported("chain-2");

        assertThat(events).extracting(e -> e.get("step") + " " + e.get("service") + " " + e.get("kind")).containsExactly(
                "Task_relay_1 start SENT", "Task_relay_2 relay SENT", "Task_relay_2 relay COMPLETED");
        assertThat(events).allSatisfy(e -> assertThat(e.get("flow")).isEqualTo("chain-2"));
    }

    @Test
    void anUndoneRunRecordsItsUndoRequestsAndEndsCompensated() {
        services.refusing.add("orders");

        var events = exported("checkout");

        assertThat(events).extracting(e -> (String) e.get("kind")).contains("UNDO_SENT").last().isEqualTo("COMPENSATED");
    }
}
