package dev.ammarsalman.tasks.api.service;

import com.fasterxml.jackson.databind.JsonNode;
import dev.ammarsalman.tasks.api.dto.SubmitTaskRequest;
import dev.ammarsalman.tasks.api.repository.StoredTaskRecord;
import java.time.Instant;
import java.util.Objects;

final class IdempotencyReplayMatcher {

    boolean matches(SubmitTaskRequest request, StoredTaskRecord existingTask) {
        return Objects.equals(request.taskType(), existingTask.taskType())
                && jsonEquals(request.payload(), existingTask.payload())
                && scheduledTimeMatches(request.scheduledTime(), existingTask.requestedScheduledTime());
    }

    private boolean jsonEquals(JsonNode left, JsonNode right) {
        return Objects.equals(left, right);
    }

    private boolean scheduledTimeMatches(Instant requestedScheduledTime, Instant existingRequestedScheduledTime) {
        return Objects.equals(
                normalizeScheduledTime(requestedScheduledTime),
                normalizeScheduledTime(existingRequestedScheduledTime));
    }

    private Instant normalizeScheduledTime(Instant scheduledTime) {
        if (scheduledTime == null) {
            return null;
        }

        long micros = scheduledTime.getNano() / 1_000L;
        long nanosRemainder = scheduledTime.getNano() % 1_000L;

        long roundedMicros = micros;
        if (nanosRemainder > 500L || (nanosRemainder == 500L && (micros & 1L) == 1L)) {
            roundedMicros += 1L;
        }
        long epochSecond = scheduledTime.getEpochSecond();

        if (roundedMicros == 1_000_000L) {
            epochSecond += 1;
            roundedMicros = 0;
        }

        return Instant.ofEpochSecond(epochSecond, roundedMicros * 1_000L);
    }
}
