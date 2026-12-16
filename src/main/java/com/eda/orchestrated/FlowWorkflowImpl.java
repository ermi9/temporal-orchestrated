package com.eda.orchestrated;

import io.temporal.activity.ActivityOptions;
import io.temporal.common.RetryOptions;
import io.temporal.failure.ActivityFailure;
import io.temporal.failure.ApplicationFailure;
import io.temporal.workflow.Async;
import io.temporal.workflow.Promise;
import io.temporal.workflow.Workflow;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * The flows the engine's benchmark runs, written by hand as a Temporal developer would, with the
 * engine's rules for retries and undo, so the two differ only in who is in control.
 *
 * <p>A step is tried three times in all, a second apart, as the engine does, unless its service
 * refuses it. A step that finished, or whose outcome is unknown, has its undo recorded; when a step
 * fails, the recorded undos run newest first. Inside a fork, a failed step stops the other branch
 * before its next step, and the join waits for every branch to settle before anything is undone,
 * so no finished step is missed.
 */
public class FlowWorkflowImpl implements FlowWorkflow {

    private static final ActivityOptions STEPS = ActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofSeconds(10))
            .setRetryOptions(RetryOptions.newBuilder()
                    .setInitialInterval(Duration.ofSeconds(1))
                    .setBackoffCoefficient(1.0)
                    .setMaximumAttempts(3)
                    .setDoNotRetry(Participants.REFUSED)
                    .build())
            .build();

    /** An undo is retried for five minutes, its pause doubling up to 30 s, as the engine does. */
    private static final ActivityOptions UNDOS = ActivityOptions.newBuilder()
            .setStartToCloseTimeout(Duration.ofSeconds(10))
            .setScheduleToCloseTimeout(Duration.ofMinutes(5))
            .setRetryOptions(RetryOptions.newBuilder()
                    .setInitialInterval(Duration.ofSeconds(1))
                    .setBackoffCoefficient(2.0)
                    .setMaximumInterval(Duration.ofSeconds(30))
                    .build())
            .build();

    private final Participants steps = Workflow.newActivityStub(Participants.class, STEPS);
    private final Participants undos = Workflow.newActivityStub(Participants.class, UNDOS);
    private final Deque<StepCall> toUndo = new ArrayDeque<>();
    private final Map<String, Object> results = new LinkedHashMap<>();
    private String run;
    private String flow;
    private Map<String, Object> input;
    private boolean failed;

    @Override
    public Outcome run(String flow, Map<String, Object> input) {
        this.run = Workflow.getInfo().getWorkflowId();
        this.flow = flow;
        this.input = input == null ? Map.of() : input;
        try {
            if (flow.equals("checkout")) {
                checkout();
            } else if (flow.matches("chain-\\d+")) {
                chain(Integer.parseInt(flow.substring("chain-".length())));
            } else {
                throw ApplicationFailure.newNonRetryableFailure("there is no flow named " + flow, "UnknownFlow");
            }
            return new Outcome("COMPLETED", results);
        } catch (ActivityFailure failure) {
            return undoAll();
        }
    }

    /** Reserve, then charge and give points while the driver is booked, then confirm. */
    private void checkout() {
        step("inventory", "inventory");
        Promise<Void> payment = Async.procedure(() -> {
            step("Task_charge", "payment");
            if (!failed) {
                step("Task_loyalty", "payment");
            }
        });
        Promise<Void> delivery = Async.procedure(() -> step("shipping", "shipping"));
        join(payment, delivery);
        step("orders", "orders");
    }

    /** Steps that do nothing, one after another; a service with one step names it. */
    private void chain(int length) {
        for (int i = 1; i <= length; i++) {
            step(length == 1 ? "relay" : "Task_relay_" + i, "relay");
        }
    }

    private static void join(Promise<?>... branches) {
        ActivityFailure first = null;
        for (var branch : branches) {
            try {
                branch.get();
            } catch (ActivityFailure failure) {
                first = first == null ? failure : first;
            }
        }
        if (first != null) {
            throw first;
        }
    }

    private void step(String step, String service) {
        try {
            var result = steps.step(new StepCall(service, run, flow, step, input, Map.copyOf(results)));
            results.put(step, result);
            toUndo.push(new StepCall(service, run, flow, step, input, result));
        } catch (ActivityFailure failure) {
            failed = true;
            if (!refused(failure)) {
                toUndo.push(new StepCall(service, run, flow, step, input, null));
            }
            throw failure;
        }
    }

    private Outcome undoAll() {
        try {
            while (!toUndo.isEmpty()) {
                undos.undo(toUndo.pop());
            }
            return new Outcome("COMPENSATED", results);
        } catch (ActivityFailure failure) {
            return new Outcome("PARKED", results);
        }
    }

    private static boolean refused(ActivityFailure failure) {
        return failure.getCause() instanceof ApplicationFailure cause && Participants.REFUSED.equals(cause.getType());
    }
}
