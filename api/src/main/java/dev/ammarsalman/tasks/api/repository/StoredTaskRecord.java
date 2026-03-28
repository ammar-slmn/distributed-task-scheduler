package dev.ammarsalman.tasks.api.repository;

import com.fasterxml.jackson.databind.JsonNode;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.TaskStatus;
import java.time.Instant;

public record StoredTaskRecord(
        long id,
        TaskStatus status,
        String taskType,
        JsonNode payload,
        JsonNode result,
        int attempts,
        int maxRetries,
        Instant requestedScheduledTime,
        Instant scheduledTime,
        Instant dispatchedAt,
        String lastError,
        DeadReason deadReason,
        String idempotencyKey,
        String correlationId,
        Instant createdAt,
        Instant updatedAt,
        Instant startedAt,
        Instant finishedAt) {
}
