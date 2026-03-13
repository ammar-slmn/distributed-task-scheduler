package dev.ammarsalman.tasks.common.message;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import dev.ammarsalman.tasks.common.DeadReason;
import java.time.Instant;

@JsonIgnoreProperties(ignoreUnknown = true)
public record TaskDlqMessage(
        long taskId,
        String taskType,
        DeadReason deadReason,
        String lastError,
        int attempts,
        int maxRetries,
        String correlationId,
        Instant occurredAt) {
}
