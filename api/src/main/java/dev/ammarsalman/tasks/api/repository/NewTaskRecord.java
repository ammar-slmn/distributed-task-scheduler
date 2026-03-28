package dev.ammarsalman.tasks.api.repository;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.Instant;

public record NewTaskRecord(
        String taskType,
        JsonNode payload,
        Instant requestedScheduledTime,
        String idempotencyKey,
        String correlationId,
        int maxRetries) {
}
