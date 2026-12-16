package com.eda.orchestrated;

import java.util.Map;

/**
 * One call to a service's step or undo, as the participant contract asks for it.
 *
 * @param service the service to call
 * @param run     the run, which is also its workflow id
 * @param flow    the flow the run runs
 * @param step    the step: the service's name if the flow has one task on it, otherwise the task's id
 * @param input   what the run was started with
 * @param results for a step, what earlier steps answered, by step; for an undo, the step's own
 *                answer, or none when it was never seen
 */
public record StepCall(
        String service, String run, String flow, String step, Map<String, Object> input, Map<String, Object> results) {

    /** The key that names this step's work in this run; its undo carries the same one. */
    public String key() {
        return run + ":" + step + ":1";
    }
}
