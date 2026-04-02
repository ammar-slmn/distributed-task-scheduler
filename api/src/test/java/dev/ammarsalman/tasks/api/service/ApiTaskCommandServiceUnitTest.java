package dev.ammarsalman.tasks.api.service;

import static dev.ammarsalman.tasks.api.support.ApiServiceTestSupport.apiProperties;
import static dev.ammarsalman.tasks.api.support.ApiServiceTestSupport.newMeterRegistry;
import static dev.ammarsalman.tasks.api.support.ApiServiceTestSupport.storedTaskRecord;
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
import dev.ammarsalman.tasks.api.dto.SubmitTaskRequest;
import dev.ammarsalman.tasks.api.dto.TaskSubmissionOutcome;
import dev.ammarsalman.tasks.api.dto.TaskSubmissionResult;
import dev.ammarsalman.tasks.api.kafka.ApiReadyTaskPublisher;
import dev.ammarsalman.tasks.api.kafka.ApiTaskEventPublisher;
import dev.ammarsalman.tasks.api.repository.StoredTaskRecord;
import dev.ammarsalman.tasks.api.repository.TaskCancelDecision;
import dev.ammarsalman.tasks.api.repository.TaskCancelOutcome;
import dev.ammarsalman.tasks.api.repository.TaskRecordRepository;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.EventType;
import dev.ammarsalman.tasks.common.TaskStatus;
import java.time.Clock;
import java.time.Instant;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DuplicateKeyException;

class ApiTaskCommandServiceUnitTest {

    private final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    private final Clock clock = dev.ammarsalman.tasks.api.support.ApiServiceTestSupport.fixedClock();

    @Test
    void submitReturnsIdempotentReplayWithoutPublishingAgain() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskEventPublisher eventPublisher = mock(ApiTaskEventPublisher.class);
        ApiReadyTaskPublisher readyPublisher = mock(ApiReadyTaskPublisher.class);
        ApiTaskCommandService service = service(repository, eventPublisher, readyPublisher);
        SubmitTaskRequest request = new SubmitTaskRequest(
                "sleep",
                objectMapper.readTree("{\"durationMs\":5000}"),
                Instant.parse("2026-03-26T10:15:30Z"),
                "idem-123");
        StoredTaskRecord existingTask = storedTaskRecord()
                .withRequestedScheduledTime(Instant.parse("2026-03-26T10:15:30Z"))
                .withScheduledTime(Instant.parse("2026-03-26T10:15:30Z"))
                .build();

        when(repository.insert(any())).thenThrow(new DuplicateKeyException("duplicate"));
        when(repository.findByIdempotencyKey("idem-123")).thenReturn(Optional.of(existingTask));

        TaskSubmissionResult result = service.submit(request, "corr-new");

        assertThat(result.outcome()).isEqualTo(TaskSubmissionOutcome.IDEMPOTENT_REPLAY);
        assertThat(result.task().correlationId()).isEqualTo("corr-existing");
        verify(eventPublisher, never()).publish(any());
        verify(readyPublisher, never()).publish(any());
    }

    @Test
    void submitThrowsConflictForIdempotencyMismatch() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskCommandService service = service(repository, mock(ApiTaskEventPublisher.class), mock(ApiReadyTaskPublisher.class));
        SubmitTaskRequest request = new SubmitTaskRequest(
                "sleep",
                objectMapper.readTree("{\"durationMs\":5000}"),
                Instant.parse("2026-03-26T10:15:30Z"),
                "idem-123");

        when(repository.insert(any())).thenThrow(new DuplicateKeyException("duplicate"));
        when(repository.findByIdempotencyKey("idem-123")).thenReturn(Optional.of(storedTaskRecord()
                .withRequestedScheduledTime(Instant.parse("2026-03-26T10:15:30Z"))
                .withScheduledTime(Instant.parse("2026-03-26T10:15:30Z"))
                .withPayload("{\"durationMs\":1000}")
                .build()));

        assertThatThrownBy(() -> service.submit(request, "corr-new"))
                .isInstanceOf(TaskIdempotencyConflictException.class);
    }

    @Test
    void submitKeepsPersistedTaskWhenSubmittedEventPublishFails() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskEventPublisher eventPublisher = mock(ApiTaskEventPublisher.class);
        ApiReadyTaskPublisher readyPublisher = mock(ApiReadyTaskPublisher.class);
        ApiTaskCommandService service = service(repository, eventPublisher, readyPublisher);
        StoredTaskRecord createdTask = storedTaskRecord().build();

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
    void cancelPublishesCancelledEventForFreshCancellation() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskEventPublisher eventPublisher = mock(ApiTaskEventPublisher.class);
        ApiTaskCommandService service = service(repository, eventPublisher, mock(ApiReadyTaskPublisher.class));
        StoredTaskRecord cancelledTask = storedTaskRecord()
                .withStatus(TaskStatus.DEAD)
                .withDeadReason(DeadReason.CANCELLED)
                .withFinishedAt(Instant.parse("2026-03-26T10:16:30Z"))
                .build();

        when(repository.cancel(42L)).thenReturn(Optional.of(new TaskCancelDecision(TaskCancelOutcome.CANCELLED_NOW, cancelledTask)));

        assertThat(service.cancel(42L).deadReason()).isEqualTo(DeadReason.CANCELLED);
        verify(eventPublisher).publish(argThat(message -> message.eventType() == EventType.TASK_CANCELLED));
    }

    @Test
    void cancelKeepsPersistedTaskWhenCancelledEventPublishFails() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskEventPublisher eventPublisher = mock(ApiTaskEventPublisher.class);
        ApiTaskCommandService service = service(repository, eventPublisher, mock(ApiReadyTaskPublisher.class));
        StoredTaskRecord cancelledTask = storedTaskRecord()
                .withStatus(TaskStatus.DEAD)
                .withDeadReason(DeadReason.CANCELLED)
                .withFinishedAt(Instant.parse("2026-03-26T10:16:30Z"))
                .build();

        when(repository.cancel(42L)).thenReturn(Optional.of(new TaskCancelDecision(TaskCancelOutcome.CANCELLED_NOW, cancelledTask)));
        org.mockito.Mockito.doThrow(new IllegalStateException("event failed"))
                .when(eventPublisher)
                .publish(any());

        assertThat(service.cancel(42L).deadReason()).isEqualTo(DeadReason.CANCELLED);
    }

    @Test
    void cancelThrowsConflictForActiveRunningTask() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskCommandService service = service(repository, mock(ApiTaskEventPublisher.class), mock(ApiReadyTaskPublisher.class));
        StoredTaskRecord activeRunningTask = storedTaskRecord()
                .withStatus(TaskStatus.RUNNING)
                .withLeaseExpiresAt(Instant.parse("2026-03-26T10:20:30Z"))
                .build();

        when(repository.cancel(42L)).thenReturn(Optional.of(new TaskCancelDecision(TaskCancelOutcome.ACTIVE_RUNNING, activeRunningTask)));

        assertThatThrownBy(() -> service.cancel(42L))
                .isInstanceOf(TaskConflictException.class)
                .hasMessageContaining("actively running");
    }

    @Test
    void cancelReturnsExistingRepresentationForRepeatedCancellationWithoutPublishing() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskEventPublisher eventPublisher = mock(ApiTaskEventPublisher.class);
        ApiTaskCommandService service = service(repository, eventPublisher, mock(ApiReadyTaskPublisher.class));
        StoredTaskRecord existingCancelledTask = storedTaskRecord()
                .withStatus(TaskStatus.DEAD)
                .withDeadReason(DeadReason.CANCELLED)
                .withFinishedAt(Instant.parse("2026-03-26T10:16:30Z"))
                .build();

        when(repository.cancel(42L)).thenReturn(Optional.of(new TaskCancelDecision(TaskCancelOutcome.ALREADY_CANCELLED, existingCancelledTask)));

        assertThat(service.cancel(42L).deadReason()).isEqualTo(DeadReason.CANCELLED);
        verify(eventPublisher, never()).publish(any());
    }

    @Test
    void cancelReturnsExistingRepresentationForTerminalNonCancelledTaskWithoutPublishing() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskEventPublisher eventPublisher = mock(ApiTaskEventPublisher.class);
        ApiTaskCommandService service = service(repository, eventPublisher, mock(ApiReadyTaskPublisher.class));
        StoredTaskRecord succeededTask = storedTaskRecord()
                .withStatus(TaskStatus.SUCCEEDED)
                .withResult("{\"success\":true}")
                .withFinishedAt(Instant.parse("2026-03-26T10:16:30Z"))
                .build();

        when(repository.cancel(42L)).thenReturn(Optional.of(new TaskCancelDecision(TaskCancelOutcome.UNCHANGED_TERMINAL, succeededTask)));

        assertThat(service.cancel(42L).status()).isEqualTo(TaskStatus.SUCCEEDED);
        verify(eventPublisher, never()).publish(any());
    }

    @Test
    void cancelThrowsNotFoundWhenTaskDoesNotExist() {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiTaskCommandService service = service(repository, mock(ApiTaskEventPublisher.class), mock(ApiReadyTaskPublisher.class));

        when(repository.cancel(42L)).thenReturn(Optional.empty());

        assertThatThrownBy(() -> service.cancel(42L))
                .isInstanceOf(TaskNotFoundException.class)
                .hasMessageContaining("42");
    }

    private ApiTaskCommandService service(
            TaskRecordRepository repository,
            ApiTaskEventPublisher eventPublisher,
            ApiReadyTaskPublisher readyPublisher) {
        return new ApiTaskCommandService(
                repository,
                eventPublisher,
                readyPublisher,
                new TaskViewMapper(),
                apiProperties(),
                clock,
                newMeterRegistry());
    }

}
