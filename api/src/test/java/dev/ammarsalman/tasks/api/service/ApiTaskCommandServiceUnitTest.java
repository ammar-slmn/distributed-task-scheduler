package dev.ammarsalman.tasks.api.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.ammarsalman.tasks.api.config.ApiProperties;
import dev.ammarsalman.tasks.api.dto.SubmitTaskRequest;
import dev.ammarsalman.tasks.api.dto.TaskSubmissionOutcome;
import dev.ammarsalman.tasks.api.kafka.ApiReadyTaskPublisher;
import dev.ammarsalman.tasks.api.kafka.ApiTaskEventPublisher;
import dev.ammarsalman.tasks.api.repository.StoredTaskRecord;
import dev.ammarsalman.tasks.api.repository.TaskRecordRepository;
import dev.ammarsalman.tasks.common.EventType;
import dev.ammarsalman.tasks.common.TaskStatus;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DuplicateKeyException;

class ApiTaskCommandServiceUnitTest {

    private final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    private final Clock clock = Clock.fixed(Instant.parse("2026-03-26T10:15:30Z"), ZoneOffset.UTC);

    @Test
    void submitReturnsIdempotentReplayWithoutPublishingAgain() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskEventPublisher eventPublisher = mock(ApiTaskEventPublisher.class);
        ApiReadyTaskPublisher readyPublisher = mock(ApiReadyTaskPublisher.class);
        ApiTaskCommandService service = new ApiTaskCommandService(
                repository,
                eventPublisher,
                readyPublisher,
                new TaskViewMapper(),
                apiProperties(),
                clock,
                new SimpleMeterRegistry());
        SubmitTaskRequest request = new SubmitTaskRequest(
                "sleep",
                objectMapper.readTree("{\"durationMs\":5000}"),
                Instant.parse("2026-03-26T10:15:30Z"),
                "idem-123");
        StoredTaskRecord existingTask = storedTask(
                42L,
                Instant.parse("2026-03-26T10:15:30Z"),
                Instant.parse("2026-03-26T10:15:30Z"),
                null,
                "idem-123",
                "corr-existing");

        when(repository.insert(any())).thenThrow(new DuplicateKeyException("duplicate"));
        when(repository.findByIdempotencyKey("idem-123")).thenReturn(Optional.of(existingTask));

        var result = service.submit(request, "corr-new");

        assertThat(result.outcome()).isEqualTo(TaskSubmissionOutcome.IDEMPOTENT_REPLAY);
        assertThat(result.task().correlationId()).isEqualTo("corr-existing");
        verify(eventPublisher, never()).publish(any());
        verify(readyPublisher, never()).publish(any());
    }

    @Test
    void submitThrowsConflictForIdempotencyMismatch() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskCommandService service = new ApiTaskCommandService(
                repository,
                mock(ApiTaskEventPublisher.class),
                mock(ApiReadyTaskPublisher.class),
                new TaskViewMapper(),
                apiProperties(),
                clock,
                new SimpleMeterRegistry());
        SubmitTaskRequest request = new SubmitTaskRequest(
                "sleep",
                objectMapper.readTree("{\"durationMs\":5000}"),
                Instant.parse("2026-03-26T10:15:30Z"),
                "idem-123");

        when(repository.insert(any())).thenThrow(new DuplicateKeyException("duplicate"));
        when(repository.findByIdempotencyKey("idem-123"))
                .thenReturn(Optional.of(storedTask(
                        42L,
                        Instant.parse("2026-03-26T10:15:30Z"),
                        Instant.parse("2026-03-26T10:15:30Z"),
                        null,
                        "idem-123",
                        "corr-existing",
                        "sleep",
                        "{\"durationMs\":1000}")));

        assertThatThrownBy(() -> service.submit(request, "corr-new"))
                .isInstanceOf(TaskIdempotencyConflictException.class);
    }

    @Test
    void submitTreatsNullScheduledTimeAsMismatchForPreviouslyFutureTask() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskCommandService service = new ApiTaskCommandService(
                repository,
                mock(ApiTaskEventPublisher.class),
                mock(ApiReadyTaskPublisher.class),
                new TaskViewMapper(),
                apiProperties(),
                clock,
                new SimpleMeterRegistry());
        SubmitTaskRequest request = new SubmitTaskRequest(
                "sleep",
                objectMapper.readTree("{\"durationMs\":5000}"),
                null,
                "idem-123");

        when(repository.insert(any())).thenThrow(new DuplicateKeyException("duplicate"));
        when(repository.findByIdempotencyKey("idem-123")).thenReturn(Optional.of(storedTask(
                42L,
                Instant.parse("2026-03-26T12:15:30Z"),
                Instant.parse("2026-03-26T12:15:30Z"),
                null,
                "idem-123",
                "corr-existing")));

        assertThatThrownBy(() -> service.submit(request, "corr-new"))
                .isInstanceOf(TaskIdempotencyConflictException.class);
    }

    @Test
    void submitTreatsNullScheduledTimeAsMismatchForPreviouslyImmediateTaskWithExplicitReplay() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskCommandService service = new ApiTaskCommandService(
                repository,
                mock(ApiTaskEventPublisher.class),
                mock(ApiReadyTaskPublisher.class),
                new TaskViewMapper(),
                apiProperties(),
                clock,
                new SimpleMeterRegistry());
        Instant explicitReplayTimestamp = Instant.parse("2026-03-26T10:15:30Z");
        SubmitTaskRequest request = new SubmitTaskRequest(
                "sleep",
                objectMapper.readTree("{\"durationMs\":5000}"),
                explicitReplayTimestamp,
                "idem-123");

        when(repository.insert(any())).thenThrow(new DuplicateKeyException("duplicate"));
        when(repository.findByIdempotencyKey("idem-123")).thenReturn(Optional.of(storedTask(
                42L,
                null,
                explicitReplayTimestamp,
                null,
                "idem-123",
                "corr-existing")));

        assertThatThrownBy(() -> service.submit(request, "corr-new"))
                .isInstanceOf(TaskIdempotencyConflictException.class);
    }

    @Test
    void submitKeepsPersistedTaskWhenSubmittedEventPublishFails() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskEventPublisher eventPublisher = mock(ApiTaskEventPublisher.class);
        ApiReadyTaskPublisher readyPublisher = mock(ApiReadyTaskPublisher.class);
        ApiTaskCommandService service = new ApiTaskCommandService(
                repository,
                eventPublisher,
                readyPublisher,
                new TaskViewMapper(),
                apiProperties(),
                clock,
                new SimpleMeterRegistry());
        StoredTaskRecord createdTask = storedTask(42L, null, Instant.parse("2026-03-26T10:15:30Z"), null, "idem-123", "corr-existing");

        when(repository.insert(any())).thenReturn(createdTask);
        org.mockito.Mockito.doThrow(new IllegalStateException("event failed"))
                .when(eventPublisher)
                .publish(any());

        assertThat(service.submit(new SubmitTaskRequest(
                        "sleep",
                        objectMapper.readTree("{\"durationMs\":5000}"),
                        null,
                        "idem-123"),
                "corr-existing").task().dispatchedAt()).isNull();
        verify(readyPublisher, never()).publish(any());
    }

    @Test
    void submitPublishesReadyTaskAndMarksDispatchedForImmediateTasks() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskEventPublisher eventPublisher = mock(ApiTaskEventPublisher.class);
        ApiReadyTaskPublisher readyPublisher = mock(ApiReadyTaskPublisher.class);
        ApiTaskCommandService service = new ApiTaskCommandService(
                repository,
                eventPublisher,
                readyPublisher,
                new TaskViewMapper(),
                apiProperties(),
                clock,
                new SimpleMeterRegistry());
        StoredTaskRecord createdTask = storedTask(42L, null, Instant.parse("2026-03-26T10:15:30Z"), null, "idem-123", "corr-existing");
        StoredTaskRecord dispatchedTask = storedTask(42L, null, Instant.parse("2026-03-26T10:15:30Z"), Instant.parse("2026-03-26T10:15:30Z"), "idem-123", "corr-existing");

        when(repository.insert(any())).thenReturn(createdTask);
        when(repository.isDueNow(42L)).thenReturn(true);
        when(repository.markDispatched(42L)).thenReturn(Optional.of(dispatchedTask));

        assertThat(service.submit(new SubmitTaskRequest(
                        "sleep",
                        objectMapper.readTree("{\"durationMs\":5000}"),
                        null,
                        "idem-123"),
                "corr-existing").task().dispatchedAt())
                .isEqualTo(Instant.parse("2026-03-26T10:15:30Z"));
        verify(eventPublisher).publish(argThat(message -> message.eventType() == EventType.TASK_SUBMITTED));
        verify(readyPublisher).publish(any());
    }

    @Test
    void submitThrowsWhenDispatchUpdateFailsAfterReadyPublish() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskCommandService service = new ApiTaskCommandService(
                repository,
                mock(ApiTaskEventPublisher.class),
                mock(ApiReadyTaskPublisher.class),
                new TaskViewMapper(),
                apiProperties(),
                clock,
                new SimpleMeterRegistry());

        when(repository.insert(any())).thenReturn(storedTask(42L, null, Instant.parse("2026-03-26T10:15:30Z"), null, "idem-123", "corr-existing"));
        when(repository.isDueNow(42L)).thenReturn(true);
        when(repository.markDispatched(42L)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.submit(new SubmitTaskRequest(
                        "sleep",
                        objectMapper.readTree("{\"durationMs\":5000}"),
                        null,
                        "idem-123"),
                "corr-existing"))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("dispatched_at update failed");
    }

    @Test
    void submitReevaluatesNearFutureTaskBeforeReadyPublish() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskEventPublisher eventPublisher = mock(ApiTaskEventPublisher.class);
        ApiReadyTaskPublisher readyPublisher = mock(ApiReadyTaskPublisher.class);
        ApiTaskCommandService service = new ApiTaskCommandService(
                repository,
                eventPublisher,
                readyPublisher,
                new TaskViewMapper(),
                apiProperties(),
                clock,
                new SimpleMeterRegistry());
        Instant scheduledTime = Instant.parse("2026-03-26T10:15:30.500Z");
        StoredTaskRecord createdTask = storedTask(42L, scheduledTime, scheduledTime, null, "idem-123", "corr-existing");
        StoredTaskRecord dispatchedTask = storedTask(42L, scheduledTime, scheduledTime, Instant.parse("2026-03-26T10:15:30Z"), "idem-123", "corr-existing");

        when(repository.insert(any())).thenReturn(createdTask);
        when(repository.isDueNow(42L)).thenReturn(true);
        when(repository.markDispatched(42L)).thenReturn(Optional.of(dispatchedTask));

        assertThat(service.submit(new SubmitTaskRequest(
                        "sleep",
                        objectMapper.readTree("{\"durationMs\":5000}"),
                        scheduledTime,
                        "idem-123"),
                "corr-existing").task().dispatchedAt())
                .isEqualTo(Instant.parse("2026-03-26T10:15:30Z"));
        verify(readyPublisher).publish(any());
    }

    private ApiProperties apiProperties() {
        ApiProperties apiProperties = new ApiProperties();
        apiProperties.setMaxRetriesDefault(5);
        return apiProperties;
    }

    private StoredTaskRecord storedTask(
            long id,
            Instant requestedScheduledTime,
            Instant scheduledTime,
            Instant dispatchedAt,
            String idempotencyKey,
            String correlationId) throws Exception {
        return storedTask(
                id,
                requestedScheduledTime,
                scheduledTime,
                dispatchedAt,
                idempotencyKey,
                correlationId,
                "sleep",
                "{\"durationMs\":5000}");
    }

    private StoredTaskRecord storedTask(
            long id,
            Instant requestedScheduledTime,
            Instant scheduledTime,
            Instant dispatchedAt,
            String idempotencyKey,
            String correlationId,
            String taskType,
            String payload) throws Exception {
        Instant createdAt = Instant.parse("2026-03-26T10:15:30Z");
        return new StoredTaskRecord(
                id,
                TaskStatus.QUEUED,
                taskType,
                objectMapper.readTree(payload),
                null,
                0,
                5,
                requestedScheduledTime,
                scheduledTime,
                dispatchedAt,
                null,
                null,
                idempotencyKey,
                correlationId,
                createdAt,
                createdAt,
                null,
                null);
    }

}
