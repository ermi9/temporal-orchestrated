package com.eda.orchestrated;

import com.google.protobuf.Timestamp;
import io.temporal.api.common.v1.Payloads;
import io.temporal.api.history.v1.HistoryEvent;
import io.temporal.client.WorkflowClient;
import io.temporal.common.converter.DataConverter;
import io.temporal.serviceclient.WorkflowServiceStubs;
import io.temporal.serviceclient.WorkflowServiceStubsOptions;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;

/**
 * Writes, in the engine's timing format, what the Temporal server recorded of each run named in
 * the load script's CSV files:
 * <ul>
 *   <li>the run's start, as SENT by {@code start} for its first step;</li>
 *   <li>each later step scheduled, as SENT, and each undo scheduled, as UNDO_SENT;</li>
 *   <li>its end, as COMPLETED or COMPENSATED.</li>
 * </ul>
 * A scheduled step is credited to the service whose answer led to it, as in the engine a step's
 * own driver hands the run on. So a step's time after its answer is the orchestrator's: the
 * answer going back to the server, the workflow deciding, and the next step being scheduled.
 *
 * <pre>java -cp orchestrator.jar com.eda.orchestrated.ExportTimings runs-*.csv &gt; history.jsonl</pre>
 */
public final class ExportTimings {

    private static final DataConverter CONVERTER = DataConverter.getDefaultInstance();

    private ExportTimings() {
    }

    public static void main(String[] files) throws IOException {
        var services = WorkflowServiceStubs.newServiceStubs(WorkflowServiceStubsOptions.newBuilder()
                .setTarget(System.getenv().getOrDefault("TEMPORAL_ADDRESS", "localhost:7233")).build());
        var client = WorkflowClient.newInstance(services);
        for (var file : files) {
            var lines = Files.readAllLines(Path.of(file));
            for (var line : lines.subList(Math.min(1, lines.size()), lines.size())) {
                var run = line.split(",", 2)[0];
                if (!run.startsWith("refused-")) {
                    linesFor(client, run).forEach(System.out::println);
                }
            }
        }
        services.shutdown();
    }

    static List<String> linesFor(WorkflowClient client, String run) {
        var lines = new ArrayList<String>();
        var scheduled = new HashMap<Long, StepCall>();
        Instant started = null;
        String flow = null;
        StepCall last = null;
        for (HistoryEvent event : client.fetchHistory(run).getEvents()) {
            var at = instant(event.getEventTime());
            if (event.hasWorkflowExecutionStartedEventAttributes()) {
                started = at;
                flow = arg(event.getWorkflowExecutionStartedEventAttributes().getInput(), 0, String.class);
            } else if (event.hasActivityTaskScheduledEventAttributes()) {
                var attributes = event.getActivityTaskScheduledEventAttributes();
                var call = arg(attributes.getInput(), 0, StepCall.class);
                scheduled.put(event.getEventId(), call);
                var undo = attributes.getActivityType().getName().equals("undo");
                if (!undo && last == null) {
                    lines.add(Timings.line(run, flow, call.step(), "start", "SENT", started));
                } else {
                    lines.add(Timings.line(run, flow, call.step(), last == null ? "start" : last.service(),
                            undo ? "UNDO_SENT" : "SENT", at));
                }
            } else if (event.hasActivityTaskCompletedEventAttributes()) {
                last = scheduled.get(event.getActivityTaskCompletedEventAttributes().getScheduledEventId());
            } else if (event.hasActivityTaskFailedEventAttributes()) {
                last = scheduled.get(event.getActivityTaskFailedEventAttributes().getScheduledEventId());
            } else if (event.hasActivityTaskTimedOutEventAttributes()) {
                last = scheduled.get(event.getActivityTaskTimedOutEventAttributes().getScheduledEventId());
            } else if (event.hasWorkflowExecutionCompletedEventAttributes() && last != null) {
                var outcome = arg(event.getWorkflowExecutionCompletedEventAttributes().getResult(), 0, Outcome.class);
                if (outcome.status().equals("COMPLETED") || outcome.status().equals("COMPENSATED")) {
                    lines.add(Timings.line(run, flow, last.step(), last.service(), outcome.status(), at));
                }
            }
        }
        return lines;
    }

    private static <T> T arg(Payloads payloads, int index, Class<T> type) {
        return CONVERTER.fromPayloads(index, Optional.of(payloads), type, type);
    }

    private static Instant instant(Timestamp time) {
        return Instant.ofEpochSecond(time.getSeconds(), time.getNanos());
    }
}
