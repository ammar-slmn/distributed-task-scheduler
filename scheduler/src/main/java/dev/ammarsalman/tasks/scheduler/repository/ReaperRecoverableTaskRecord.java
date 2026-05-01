package dev.ammarsalman.tasks.scheduler.repository;

import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.TaskStatus;
import java.time.Instant;

public record ReaperRecoverableTaskRecord(
        long id,
        TaskStatus status,
        String taskType,
        int attempts,
        int maxRetries,
        Instant scheduledTime,
        String leaseOwner,
        Instant leaseExpiresAt,
        Instant heartbeatAt,
        String lastError,
        DeadReason deadReason,
        String correlationId,
        Instant deadSideEffectsPendingAt,
        Instant createdAt,
        Instant finishedAt,
        boolean dueNow) {

    public ReaperRecoverableTaskRecord(
            long id,
            TaskStatus status,
            String taskType,
            int attempts,
            int maxRetries,
            Instant scheduledTime,
            String leaseOwner,
            Instant leaseExpiresAt,
            Instant heartbeatAt,
            String lastError,
            DeadReason deadReason,
            String correlationId,
            Instant deadSideEffectsPendingAt,
            Instant finishedAt,
            boolean dueNow) {
        this(id, status, taskType, attempts, maxRetries, scheduledTime, leaseOwner, leaseExpiresAt, heartbeatAt,
                lastError, deadReason, correlationId, deadSideEffectsPendingAt, null, finishedAt, dueNow);
    }
}
