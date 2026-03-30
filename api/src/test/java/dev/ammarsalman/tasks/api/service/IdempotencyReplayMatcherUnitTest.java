package dev.ammarsalman.tasks.api.service;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.ammarsalman.tasks.api.dto.SubmitTaskRequest;
import dev.ammarsalman.tasks.api.repository.StoredTaskRecord;
import dev.ammarsalman.tasks.common.TaskStatus;
import java.time.Instant;
import org.junit.jupiter.api.Test;

class IdempotencyReplayMatcherUnitTest {

    private final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    private final IdempotencyReplayMatcher matcher = new IdempotencyReplayMatcher();

    @Test
    void matchesWhenScheduledTimeOnlyDiffersBelowMicrosecondPrecision() throws Exception {
        Instant replayScheduledTime = Instant.parse("2026-03-26T10:15:30.123456789Z");

        assertThat(matcher.matches(
                        request(replayScheduledTime),
                        storedTask(Instant.parse("2026-03-26T10:15:30.123457Z"), "sleep", "{\"durationMs\":5000}")))
                .isTrue();
    }

    @Test
    void matchesWhenScheduledTimeIsExactlyHalfMicrosecondAndStoredUsingTieToEven() throws Exception {
        Instant replayScheduledTime = Instant.parse("2026-03-26T10:15:30.123456500Z");

        assertThat(matcher.matches(
                        request(replayScheduledTime),
                        storedTask(Instant.parse("2026-03-26T10:15:30.123456Z"), "sleep", "{\"durationMs\":5000}")))
                .isTrue();
    }

    @Test
    void doesNotMatchWhenNullScheduledTimeReplaysPreviouslyFutureTask() throws Exception {
        assertThat(matcher.matches(
                        request(null),
                        storedTask(Instant.parse("2026-03-26T12:15:30Z"), "sleep", "{\"durationMs\":5000}")))
                .isFalse();
    }

    @Test
    void doesNotMatchWhenExplicitScheduledTimeReplaysPreviouslyImmediateTask() throws Exception {
        assertThat(matcher.matches(
                        request(Instant.parse("2026-03-26T10:15:30Z")),
                        storedTask(null, "sleep", "{\"durationMs\":5000}")))
                .isFalse();
    }

    @Test
    void doesNotMatchWhenTaskTypeOrPayloadDiffer() throws Exception {
        assertThat(matcher.matches(
                        new SubmitTaskRequest(
                                "cpu_burn",
                                objectMapper.readTree("{\"durationMs\":1000}"),
                                Instant.parse("2026-03-26T10:15:30Z"),
                                "idem-123"),
                        storedTask(Instant.parse("2026-03-26T10:15:30Z"), "sleep", "{\"durationMs\":5000}")))
                .isFalse();
    }

    private SubmitTaskRequest request(Instant scheduledTime) throws Exception {
        return new SubmitTaskRequest(
                "sleep",
                objectMapper.readTree("{\"durationMs\":5000}"),
                scheduledTime,
                "idem-123");
    }

    private StoredTaskRecord storedTask(Instant requestedScheduledTime, String taskType, String payload) throws Exception {
        Instant createdAt = Instant.parse("2026-03-26T10:15:30Z");
        return new StoredTaskRecord(
                42L,
                TaskStatus.QUEUED,
                taskType,
                objectMapper.readTree(payload),
                null,
                0,
                5,
                requestedScheduledTime,
                requestedScheduledTime == null ? createdAt : requestedScheduledTime,
                null,
                null,
                null,
                null,
                null,
                null,
                "idem-123",
                "corr-existing",
                createdAt,
                createdAt,
                null,
                null);
    }
}
