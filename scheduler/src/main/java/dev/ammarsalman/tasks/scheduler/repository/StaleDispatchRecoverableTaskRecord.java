package dev.ammarsalman.tasks.scheduler.repository;

import java.time.Instant;

public record StaleDispatchRecoverableTaskRecord(
        long id,
        String taskType,
        String correlationId,
        Instant dispatchedAt) {
}
