package com.eda.orchestrated;

import java.util.Map;

/**
 * How a run ended: {@code COMPLETED}, {@code COMPENSATED} once every finished step was undone, or
 * {@code PARKED} when an undo kept failing and needs a person.
 */
public record Outcome(String status, Map<String, Object> results) {}
