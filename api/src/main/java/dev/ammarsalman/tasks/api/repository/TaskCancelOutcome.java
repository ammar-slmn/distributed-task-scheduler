package dev.ammarsalman.tasks.api.repository;

public enum TaskCancelOutcome {
    CANCELLED_NOW,
    ACTIVE_RUNNING,
    ALREADY_CANCELLED,
    UNCHANGED_TERMINAL
}
