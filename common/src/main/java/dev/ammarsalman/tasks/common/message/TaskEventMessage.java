package dev.ammarsalman.tasks.common.message;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import dev.ammarsalman.tasks.common.EventType;
import dev.ammarsalman.tasks.common.TaskStatus;
import java.time.Instant;

@JsonIgnoreProperties(ignoreUnknown = true)
public record TaskEventMessage(
        String eventId,
        EventType eventType,
        long taskId,
        TaskStatus status,
        int attempt,
        String correlationId,
        String source,
        Instant occurredAt) {
}
