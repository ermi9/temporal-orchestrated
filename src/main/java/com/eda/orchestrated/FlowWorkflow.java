package com.eda.orchestrated;

import io.temporal.workflow.WorkflowInterface;
import io.temporal.workflow.WorkflowMethod;
import java.util.Map;

/** Runs one flow; the workflow id is the run's id. */
@WorkflowInterface
public interface FlowWorkflow {

    String TASK_QUEUE = "flows";

    @WorkflowMethod(name = "flow")
    Outcome run(String flow, Map<String, Object> input);
}
