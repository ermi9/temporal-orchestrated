package com.eda.orchestrated;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.temporal.worker.tuning.PollerBehaviorAutoscaling;
import org.junit.jupiter.api.Test;

class MainTest {

    @Test
    void autoscalesBothKindsOfPoller() {
        var options = Main.workerOptions("autoscaling");

        assertInstanceOf(PollerBehaviorAutoscaling.class, options.getWorkflowTaskPollersBehavior());
        assertInstanceOf(PollerBehaviorAutoscaling.class, options.getActivityTaskPollersBehavior());
    }

    @Test
    void leavesTheSdkDefaultsWhenPollersAreFixed() {
        assertNull(Main.workerOptions("fixed").getWorkflowTaskPollersBehavior());
    }

    @Test
    void refusesAnUnknownPollerSetting() {
        assertThrows(IllegalArgumentException.class, () -> Main.workerOptions("many"));
    }
}
