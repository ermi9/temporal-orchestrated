package com.eda.orchestrated;

import static org.assertj.core.api.Assertions.assertThat;

import io.temporal.client.WorkflowOptions;
import io.temporal.failure.ApplicationFailure;
import io.temporal.testing.TestWorkflowEnvironment;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class FlowWorkflowTest {

    /** Services that do every step, except those told to refuse, to fail, or to fail undoing. */
    static final class FakeServices implements Participants {
        final List<String> calls = new CopyOnWriteArrayList<>();
        final Set<String> refusing = ConcurrentHashMap.newKeySet();
        final Set<String> failing = ConcurrentHashMap.newKeySet();
        final Set<String> failingUndo = ConcurrentHashMap.newKeySet();

        @Override
        public Map<String, Object> step(StepCall call) {
            calls.add("do " + call.step());
            if (refusing.contains(call.step())) {
                throw ApplicationFailure.newNonRetryableFailure("no", Participants.REFUSED);
            }
            if (failing.contains(call.step())) {
                throw ApplicationFailure.newFailure("down", "Uncertain");
            }
            return Map.of("did", call.step());
        }

        @Override
        public void undo(StepCall call) {
            calls.add("undo " + call.step());
            if (failingUndo.contains(call.step())) {
                throw ApplicationFailure.newFailure("down", "UndoFailed");
            }
        }
    }

    private final FakeServices services = new FakeServices();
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

    private Outcome run(String flow) {
        var workflow = environment.getWorkflowClient().newWorkflowStub(FlowWorkflow.class,
                WorkflowOptions.newBuilder().setTaskQueue(FlowWorkflow.TASK_QUEUE).setWorkflowId(flow + "-1").build());
        return workflow.run(flow, Map.of("sku", "pen"));
    }

    @Test
    void aChainRunsItsRelayStepsInOrder() {
        var outcome = run("chain-3");

        assertThat(outcome.status()).isEqualTo("COMPLETED");
        assertThat(services.calls).containsExactly("do Task_relay_1", "do Task_relay_2", "do Task_relay_3");
    }

    @Test
    void aOneStepChainNamesItsStepAfterTheService() {
        run("chain-1");

        assertThat(services.calls).containsExactly("do relay");
    }

    @Test
    void aCheckoutRunsTheBranchesBetweenReservingAndConfirming() {
        var outcome = run("checkout");

        assertThat(outcome.status()).isEqualTo("COMPLETED");
        assertThat(outcome.results()).containsOnlyKeys("inventory", "Task_charge", "Task_loyalty", "shipping", "orders");
        assertThat(services.calls.get(0)).isEqualTo("do inventory");
        assertThat(services.calls.get(4)).isEqualTo("do orders");
        assertThat(services.calls.indexOf("do Task_charge")).isLessThan(services.calls.indexOf("do Task_loyalty"));
    }

    @Test
    void aRefusedBranchUndoesTheOtherBranchAndTheStepsBeforeTheForkButNotItself() {
        services.refusing.add("shipping");

        var outcome = run("checkout");

        assertThat(outcome.status()).isEqualTo("COMPENSATED");
        assertThat(services.calls).doesNotContain("do orders", "undo shipping");
        assertThat(services.calls).contains("undo Task_charge", "undo inventory");
        assertThat(services.calls.get(services.calls.size() - 1)).isEqualTo("undo inventory");
        if (services.calls.contains("do Task_loyalty")) {
            assertThat(services.calls.indexOf("undo Task_loyalty")).isLessThan(services.calls.indexOf("undo Task_charge"));
        }
    }

    @Test
    void aStepThatKeepsFailingIsTriedThreeTimesAndUndoneWithTheRest() {
        services.failing.add("orders");

        var outcome = run("checkout");

        assertThat(outcome.status()).isEqualTo("COMPENSATED");
        assertThat(services.calls.stream().filter("do orders"::equals)).hasSize(3);
        assertThat(services.calls.subList(services.calls.size() - 5, services.calls.size()))
                .first().isEqualTo("undo orders");
        assertThat(services.calls).endsWith("undo inventory");
    }

    @Test
    void anUndoThatKeepsFailingParksTheRun() {
        services.refusing.add("orders");
        services.failingUndo.add("shipping");

        var outcome = run("checkout");

        assertThat(outcome.status()).isEqualTo("PARKED");
        assertThat(services.calls).doesNotContain("undo inventory");
    }
}
