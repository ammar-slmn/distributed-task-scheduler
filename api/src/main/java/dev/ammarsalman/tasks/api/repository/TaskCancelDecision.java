package dev.ammarsalman.tasks.api.repository;

public record TaskCancelDecision(TaskCancelOutcome outcome, StoredTaskRecord task) {
}
