package dev.ammarsalman.tasks.api.dto;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.TaskStatus;
import java.time.Instant;

public record TaskView(
        long id,
        TaskStatus status,
        @JsonProperty("task_type") String taskType,
        JsonNode payload,
        JsonNode result,
        int attempts,
        @JsonProperty("max_retries") int maxRetries,
        @JsonProperty("scheduled_time") Instant scheduledTime,
        @JsonProperty("dispatched_at") Instant dispatchedAt,
        @JsonProperty("last_error") String lastError,
        @JsonProperty("dead_reason") DeadReason deadReason,
        @JsonProperty("idempotency_key") String idempotencyKey,
        @JsonProperty("correlation_id") String correlationId,
        @JsonProperty("created_at") Instant createdAt,
        @JsonProperty("updated_at") Instant updatedAt,
        @JsonProperty("started_at") Instant startedAt,
        @JsonProperty("finished_at") Instant finishedAt) {
}
