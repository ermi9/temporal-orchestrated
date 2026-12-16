package com.eda.orchestrated;

import io.temporal.activity.ActivityInterface;
import io.temporal.activity.ActivityMethod;
import java.util.Map;

/** The services' steps and undos, as Temporal activities. */
@ActivityInterface
public interface Participants {

    /** A failure of this type means the service refused the step and committed nothing. */
    String REFUSED = "Refused";

    /**
     * Does a step and answers its result. Fails with {@link #REFUSED} when the service refused it;
     * any other failure leaves unknown whether the work happened.
     */
    @ActivityMethod(name = "step")
    Map<String, Object> step(StepCall call);

    @ActivityMethod(name = "undo")
    void undo(StepCall call);
}
