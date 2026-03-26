package dev.ammarsalman.tasks.api.dto;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Size;
import java.time.Instant;

public record SubmitTaskRequest(
        @JsonProperty("task_type") @NotBlank @Size(max = 100) String taskType,
        @NotNull JsonNode payload,
        @JsonProperty("scheduled_time") Instant scheduledTime,
        @JsonProperty("idempotency_key") @Size(max = 255) String idempotencyKey) {
}
