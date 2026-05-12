package dev.ammarsalman.tasks.common.observability;

import dev.ammarsalman.tasks.common.TaskTypes;
import java.util.Locale;

public final class ObservabilityTagValues {

    public static final String API = "api";
    public static final String ERROR = "error";
    public static final String REAPER = "reaper";
    public static final String SCHEDULER = "scheduler";
    public static final String SUCCESS = "success";
    public static final String WORKER = "worker";

    public static String normalise(String value) {
        if (value == null || value.isBlank()) {
            return "unknown";
        }

        String normalised = value.toLowerCase(Locale.ROOT).replaceAll("[^a-z0-9]+", "_");
        normalised = normalised.replaceAll("^_+|_+$", "");
        return normalised.isBlank() ? "unknown" : normalised;
    }

    public static String taskType(String value) {
        String normalised = normalise(value);
        return switch (normalised) {
            case TaskTypes.SLEEP, TaskTypes.CPU_BURN, TaskTypes.POISON_FAIL -> normalised;
            default -> "unknown";
        };
    }

    private ObservabilityTagValues() {
    }
}
