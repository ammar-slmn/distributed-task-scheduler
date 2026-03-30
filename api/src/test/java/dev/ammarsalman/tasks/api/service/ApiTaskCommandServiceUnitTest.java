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
import dev.ammarsalman.tasks.api.repository.TaskCancelDecision;
import dev.ammarsalman.tasks.api.repository.TaskCancelOutcome;
import dev.ammarsalman.tasks.api.repository.TaskRecordRepository;
import dev.ammarsalman.tasks.common.DeadReason;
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
                TaskStatus.QUEUED,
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
    void submitReturnsIdempotentReplayWhenScheduledTimeOnlyDiffersBelowMicrosecondPrecision() throws Exception {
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
        Instant replayScheduledTime = Instant.parse("2026-03-26T10:15:30.123456789Z");
        SubmitTaskRequest request = new SubmitTaskRequest(
                "sleep",
                objectMapper.readTree("{\"durationMs\":5000}"),
                replayScheduledTime,
                "idem-123");
        StoredTaskRecord existingTask = storedTask(
                42L,
                TaskStatus.QUEUED,
                Instant.parse("2026-03-26T10:15:30.123457Z"),
                Instant.parse("2026-03-26T10:15:30.123457Z"),
                null,
                "idem-123",
                "corr-existing");

        when(repository.insert(any())).thenThrow(new DuplicateKeyException("duplicate"));
        when(repository.findByIdempotencyKey("idem-123")).thenReturn(Optional.of(existingTask));

        var result = service.submit(request, "corr-new");

        assertThat(result.outcome()).isEqualTo(TaskSubmissionOutcome.IDEMPOTENT_REPLAY);
        assertThat(result.task().id()).isEqualTo(42L);
        verify(eventPublisher, never()).publish(any());
        verify(readyPublisher, never()).publish(any());
    }

    @Test
    void submitReturnsIdempotentReplayWhenScheduledTimeIsExactlyHalfMicrosecondAndStoredUsingTieToEven() throws Exception {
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
        Instant replayScheduledTime = Instant.parse("2026-03-26T10:15:30.123456500Z");
        SubmitTaskRequest request = new SubmitTaskRequest(
                "sleep",
                objectMapper.readTree("{\"durationMs\":5000}"),
                replayScheduledTime,
                "idem-123");
        StoredTaskRecord existingTask = storedTask(
                42L,
                TaskStatus.QUEUED,
                Instant.parse("2026-03-26T10:15:30.123456Z"),
                Instant.parse("2026-03-26T10:15:30.123456Z"),
                null,
                "idem-123",
                "corr-existing");

        when(repository.insert(any())).thenThrow(new DuplicateKeyException("duplicate"));
        when(repository.findByIdempotencyKey("idem-123")).thenReturn(Optional.of(existingTask));

        var result = service.submit(request, "corr-new");

        assertThat(result.outcome()).isEqualTo(TaskSubmissionOutcome.IDEMPOTENT_REPLAY);
        assertThat(result.task().id()).isEqualTo(42L);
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
                        TaskStatus.QUEUED,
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
                TaskStatus.QUEUED,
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
                TaskStatus.QUEUED,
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
        StoredTaskRecord createdTask = storedTask(42L, TaskStatus.QUEUED, null, Instant.parse("2026-03-26T10:15:30Z"), null, "idem-123", "corr-existing");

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
        StoredTaskRecord createdTask = storedTask(42L, TaskStatus.QUEUED, null, Instant.parse("2026-03-26T10:15:30Z"), null, "idem-123", "corr-existing");
        StoredTaskRecord dispatchedTask = storedTask(42L, TaskStatus.QUEUED, null, Instant.parse("2026-03-26T10:15:30Z"), Instant.parse("2026-03-26T10:15:30Z"), "idem-123", "corr-existing");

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

        when(repository.insert(any())).thenReturn(storedTask(42L, TaskStatus.QUEUED, null, Instant.parse("2026-03-26T10:15:30Z"), null, "idem-123", "corr-existing"));
        when(repository.isDueNow(42L)).thenReturn(true);
        when(repository.markDispatched(42L)).thenReturn(Optional.empty());
        when(repository.findById(42L)).thenReturn(Optional.of(storedTask(42L, TaskStatus.QUEUED, null, Instant.parse("2026-03-26T10:15:30Z"), null, "idem-123", "corr-existing")));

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
    void submitReturnsCancelledRepresentationWhenTaskIsCancelledAfterReadyPublishBeforeDispatchMark() throws Exception {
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
        StoredTaskRecord createdTask = storedTask(42L, TaskStatus.QUEUED, null, Instant.parse("2026-03-26T10:15:30Z"), null, "idem-123", "corr-existing");
        StoredTaskRecord cancelledTask = storedTask(
                42L,
                TaskStatus.DEAD,
                null,
                Instant.parse("2026-03-26T10:15:30Z"),
                null,
                "idem-123",
                "corr-existing",
                DeadReason.CANCELLED,
                null,
                null,
                Instant.parse("2026-03-26T10:16:30Z"));

        when(repository.insert(any())).thenReturn(createdTask);
        when(repository.isDueNow(42L)).thenReturn(true);
        when(repository.markDispatched(42L)).thenReturn(Optional.empty());
        when(repository.findById(42L)).thenReturn(Optional.of(cancelledTask));

        var result = service.submit(new SubmitTaskRequest(
                        "sleep",
                        objectMapper.readTree("{\"durationMs\":5000}"),
                        null,
                        "idem-123"),
                "corr-existing");

        assertThat(result.outcome()).isEqualTo(TaskSubmissionOutcome.CREATED);
        assertThat(result.task().status()).isEqualTo(TaskStatus.DEAD);
        assertThat(result.task().deadReason()).isEqualTo(DeadReason.CANCELLED);
        assertThat(result.task().dispatchedAt()).isNull();
        verify(eventPublisher).publish(argThat(message -> message.eventType() == EventType.TASK_SUBMITTED));
        verify(readyPublisher).publish(any());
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
        StoredTaskRecord createdTask = storedTask(42L, TaskStatus.QUEUED, scheduledTime, scheduledTime, null, "idem-123", "corr-existing");
        StoredTaskRecord dispatchedTask = storedTask(42L, TaskStatus.QUEUED, scheduledTime, scheduledTime, Instant.parse("2026-03-26T10:15:30Z"), "idem-123", "corr-existing");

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

    @Test
    void cancelPublishesCancelledEventForFreshCancellation() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskEventPublisher eventPublisher = mock(ApiTaskEventPublisher.class);
        ApiTaskCommandService service = new ApiTaskCommandService(
                repository,
                eventPublisher,
                mock(ApiReadyTaskPublisher.class),
                new TaskViewMapper(),
                apiProperties(),
                clock,
                new SimpleMeterRegistry());
        StoredTaskRecord cancelledTask = storedTask(
                42L,
                TaskStatus.DEAD,
                null,
                Instant.parse("2026-03-26T10:15:30Z"),
                null,
                "idem-123",
                "corr-existing",
                DeadReason.CANCELLED,
                null,
                null,
                Instant.parse("2026-03-26T10:16:30Z"));

        when(repository.cancel(42L)).thenReturn(Optional.of(new TaskCancelDecision(TaskCancelOutcome.CANCELLED_NOW, cancelledTask)));

        assertThat(service.cancel(42L).deadReason()).isEqualTo(DeadReason.CANCELLED);
        verify(eventPublisher).publish(argThat(message -> message.eventType() == EventType.TASK_CANCELLED));
    }

    @Test
    void cancelKeepsPersistedTaskWhenCancelledEventPublishFails() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskEventPublisher eventPublisher = mock(ApiTaskEventPublisher.class);
        ApiTaskCommandService service = new ApiTaskCommandService(
                repository,
                eventPublisher,
                mock(ApiReadyTaskPublisher.class),
                new TaskViewMapper(),
                apiProperties(),
                clock,
                new SimpleMeterRegistry());
        StoredTaskRecord cancelledTask = storedTask(
                42L,
                TaskStatus.DEAD,
                null,
                Instant.parse("2026-03-26T10:15:30Z"),
                null,
                "idem-123",
                "corr-existing",
                DeadReason.CANCELLED,
                null,
                null,
                Instant.parse("2026-03-26T10:16:30Z"));

        when(repository.cancel(42L)).thenReturn(Optional.of(new TaskCancelDecision(TaskCancelOutcome.CANCELLED_NOW, cancelledTask)));
        org.mockito.Mockito.doThrow(new IllegalStateException("event failed"))
                .when(eventPublisher)
                .publish(any());

        assertThat(service.cancel(42L).deadReason()).isEqualTo(DeadReason.CANCELLED);
    }

    @Test
    void cancelThrowsConflictForActiveRunningTask() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskCommandService service = new ApiTaskCommandService(
                repository,
                mock(ApiTaskEventPublisher.class),
                mock(ApiReadyTaskPublisher.class),
                new TaskViewMapper(),
                apiProperties(),
                clock,
                new SimpleMeterRegistry());
        StoredTaskRecord activeRunningTask = storedTask(
                42L,
                TaskStatus.RUNNING,
                null,
                Instant.parse("2026-03-26T10:15:30Z"),
                null,
                "idem-123",
                "corr-existing",
                null,
                Instant.parse("2026-03-26T10:20:30Z"),
                null,
                null);

        when(repository.cancel(42L)).thenReturn(Optional.of(new TaskCancelDecision(TaskCancelOutcome.ACTIVE_RUNNING, activeRunningTask)));

        assertThatThrownBy(() -> service.cancel(42L))
                .isInstanceOf(TaskConflictException.class)
                .hasMessageContaining("actively running");
    }

    @Test
    void cancelReturnsExistingRepresentationForRepeatedCancellationWithoutPublishing() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskEventPublisher eventPublisher = mock(ApiTaskEventPublisher.class);
        ApiTaskCommandService service = new ApiTaskCommandService(
                repository,
                eventPublisher,
                mock(ApiReadyTaskPublisher.class),
                new TaskViewMapper(),
                apiProperties(),
                clock,
                new SimpleMeterRegistry());
        StoredTaskRecord existingCancelledTask = storedTask(
                42L,
                TaskStatus.DEAD,
                null,
                Instant.parse("2026-03-26T10:15:30Z"),
                null,
                "idem-123",
                "corr-existing",
                DeadReason.CANCELLED,
                null,
                null,
                Instant.parse("2026-03-26T10:16:30Z"));

        when(repository.cancel(42L)).thenReturn(Optional.of(new TaskCancelDecision(TaskCancelOutcome.ALREADY_CANCELLED, existingCancelledTask)));

        assertThat(service.cancel(42L).deadReason()).isEqualTo(DeadReason.CANCELLED);
        verify(eventPublisher, never()).publish(any());
    }

    @Test
    void cancelReturnsExistingRepresentationForTerminalNonCancelledTaskWithoutPublishing() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskEventPublisher eventPublisher = mock(ApiTaskEventPublisher.class);
        ApiTaskCommandService service = new ApiTaskCommandService(
                repository,
                eventPublisher,
                mock(ApiReadyTaskPublisher.class),
                new TaskViewMapper(),
                apiProperties(),
                clock,
                new SimpleMeterRegistry());
        StoredTaskRecord succeededTask = storedTask(
                42L,
                TaskStatus.SUCCEEDED,
                null,
                Instant.parse("2026-03-26T10:15:30Z"),
                null,
                "idem-123",
                "corr-existing",
                null,
                null,
                "{\"success\":true}",
                Instant.parse("2026-03-26T10:16:30Z"));

        when(repository.cancel(42L)).thenReturn(Optional.of(new TaskCancelDecision(TaskCancelOutcome.UNCHANGED_TERMINAL, succeededTask)));

        assertThat(service.cancel(42L).status()).isEqualTo(TaskStatus.SUCCEEDED);
        verify(eventPublisher, never()).publish(any());
    }

    @Test
    void cancelThrowsNotFoundWhenTaskDoesNotExist() {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskCommandService service = new ApiTaskCommandService(
                repository,
                mock(ApiTaskEventPublisher.class),
                mock(ApiReadyTaskPublisher.class),
                new TaskViewMapper(),
                apiProperties(),
                clock,
                new SimpleMeterRegistry());

        when(repository.cancel(42L)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.cancel(42L))
                .isInstanceOf(TaskNotFoundException.class)
                .hasMessageContaining("42");
    }

    private ApiProperties apiProperties() {
        ApiProperties apiProperties = new ApiProperties();
        apiProperties.setMaxRetriesDefault(5);
        return apiProperties;
    }

    private StoredTaskRecord storedTask(
            long id,
            TaskStatus status,
            Instant requestedScheduledTime,
            Instant scheduledTime,
            Instant dispatchedAt,
            String idempotencyKey,
            String correlationId) throws Exception {
        return storedTask(
                id,
                status,
                requestedScheduledTime,
                scheduledTime,
                dispatchedAt,
                idempotencyKey,
                correlationId,
                null,
                null,
                null,
                null);
    }

    private StoredTaskRecord storedTask(
            long id,
            TaskStatus status,
            Instant requestedScheduledTime,
            Instant scheduledTime,
            Instant dispatchedAt,
            String idempotencyKey,
            String correlationId,
            DeadReason deadReason,
            Instant leaseExpiresAt,
            String result,
            Instant finishedAt) throws Exception {
        return storedTask(
                id,
                status,
                requestedScheduledTime,
                scheduledTime,
                dispatchedAt,
                idempotencyKey,
                correlationId,
                "sleep",
                "{\"durationMs\":5000}",
                deadReason,
                leaseExpiresAt,
                null,
                result,
                finishedAt);
    }

    private StoredTaskRecord storedTask(
            long id,
            TaskStatus status,
            Instant requestedScheduledTime,
            Instant scheduledTime,
            Instant dispatchedAt,
            String idempotencyKey,
            String correlationId,
            String taskType,
            String payload) throws Exception {
        return storedTask(
                id,
                status,
                requestedScheduledTime,
                scheduledTime,
                dispatchedAt,
                idempotencyKey,
                correlationId,
                taskType,
                payload,
                null,
                null,
                null,
                null,
                null);
    }

    private StoredTaskRecord storedTask(
            long id,
            TaskStatus status,
            Instant requestedScheduledTime,
            Instant scheduledTime,
            Instant dispatchedAt,
            String idempotencyKey,
            String correlationId,
            String taskType,
            String payload,
            DeadReason deadReason,
            Instant leaseExpiresAt,
            String lastError,
            String result,
            Instant finishedAt) throws Exception {
        Instant createdAt = Instant.parse("2026-03-26T10:15:30Z");
        return new StoredTaskRecord(
                id,
                status,
                taskType,
                objectMapper.readTree(payload),
                result == null ? null : objectMapper.readTree(result),
                0,
                5,
                requestedScheduledTime,
                scheduledTime,
                dispatchedAt,
                leaseExpiresAt == null ? null : "worker-1",
                leaseExpiresAt,
                leaseExpiresAt == null ? null : leaseExpiresAt.minusSeconds(5),
                lastError,
                deadReason,
                idempotencyKey,
                correlationId,
                createdAt,
                createdAt,
                null,
                finishedAt);
    }

}
