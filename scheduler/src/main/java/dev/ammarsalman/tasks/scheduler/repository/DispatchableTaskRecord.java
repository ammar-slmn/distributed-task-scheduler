package dev.ammarsalman.tasks.scheduler.repository;

import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.TaskStatus;
import java.time.Instant;

public record DispatchableTaskRecord(
        long id,
        TaskStatus status,
        String taskType,
        Instant scheduledTime,
        Instant dispatchedAt,
        DeadReason deadReason,
        String correlationId) {
}
