package com.eda.orchestrated;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Clock;
import java.util.LinkedHashMap;

/**
 * Timing events in the engine's format, one JSON object per line: run, flow, step, service,
 * kind and at. The worker writes when it picked up, called and heard back from each step and
 * undo; {@link ExportTimings} adds what the Temporal server recorded.
 */
public interface Timings {

    Timings NONE = (call, kind) -> {};

    void record(StepCall call, String kind);

    /** Appends to a file, or records nothing when no file is named. */
    static Timings toFile(String file) {
        if (file == null || file.isBlank()) {
            return NONE;
        }
        try {
            var out = Files.newBufferedWriter(Path.of(file), StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            return new FileTimings(out, Clock.systemUTC());
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    static String line(String run, String flow, String step, String service, String kind, java.time.Instant at) {
        var event = new LinkedHashMap<String, Object>();
        event.put("run", run);
        event.put("flow", flow);
        event.put("step", step);
        event.put("service", service);
        event.put("kind", kind);
        event.put("at", at.toString());
        try {
            return new ObjectMapper().writeValueAsString(event);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    final class FileTimings implements Timings {
        private final BufferedWriter out;
        private final Clock clock;

        FileTimings(BufferedWriter out, Clock clock) {
            this.out = out;
            this.clock = clock;
        }

        @Override
        public synchronized void record(StepCall call, String kind) {
            try {
                out.write(line(call.run(), call.flow(), call.step(), call.service(), kind, clock.instant()));
                out.newLine();
                out.flush();
            } catch (IOException e) {
                // A lost timing event costs a gap in a table, never a step.
            }
        }
    }
}
