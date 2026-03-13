package dev.ammarsalman.tasks.common.message;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.time.Instant;

@JsonIgnoreProperties(ignoreUnknown = true)
public record ReadyTaskMessage(
        long taskId,
        String taskType,
        String correlationId,
        Instant publishedAt) {
}
