package dev.ammarsalman.tasks.api.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import dev.ammarsalman.tasks.api.kafka.ApiReadyTaskPublisher;
import dev.ammarsalman.tasks.api.repository.StoredTaskRecord;
import dev.ammarsalman.tasks.api.repository.TaskRecordRepository;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.TaskStatus;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class ImmediateTaskDispatcherUnitTest {

    private final ObjectMapper objectMapper = new ObjectMapper().registerModule(new JavaTimeModule());
    private final Clock clock = Clock.fixed(Instant.parse("2026-03-26T10:15:30Z"), ZoneOffset.UTC);

    @Test
    void returnsStoredTaskWhenTaskIsNotDueNow() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiReadyTaskPublisher readyPublisher = mock(ApiReadyTaskPublisher.class);
        ImmediateTaskDispatcher dispatcher = new ImmediateTaskDispatcher(repository, readyPublisher, clock, new SimpleMeterRegistry());
        StoredTaskRecord createdTask = storedTask(42L, TaskStatus.QUEUED, null, Instant.parse("2026-03-26T10:15:30Z"), null, null, null);

        when(repository.isDueNow(42L)).thenReturn(false);

        assertThat(dispatcher.dispatchIfDueNow(createdTask)).isEqualTo(createdTask);
        verify(readyPublisher, never()).publish(argThat(message -> true));
        verify(repository, never()).markDispatched(42L);
    }

    @Test
    void publishesReadyTaskAndMarksDispatchedForImmediateTasks() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiReadyTaskPublisher readyPublisher = mock(ApiReadyTaskPublisher.class);
        ImmediateTaskDispatcher dispatcher = new ImmediateTaskDispatcher(repository, readyPublisher, clock, new SimpleMeterRegistry());
        StoredTaskRecord createdTask = storedTask(42L, TaskStatus.QUEUED, null, Instant.parse("2026-03-26T10:15:30Z"), null, null, null);
        StoredTaskRecord dispatchedTask = storedTask(42L, TaskStatus.QUEUED, null, Instant.parse("2026-03-26T10:15:30Z"), Instant.parse("2026-03-26T10:15:30Z"), null, null);

        when(repository.isDueNow(42L)).thenReturn(true);
        when(repository.markDispatched(42L)).thenReturn(Optional.of(dispatchedTask));

        assertThat(dispatcher.dispatchIfDueNow(createdTask)).isEqualTo(dispatchedTask);
        verify(readyPublisher).publish(argThat(message -> message.taskId() == 42L
                && message.taskType().equals("sleep")
                && message.correlationId().equals("corr-existing")
                && message.publishedAt().equals(Instant.parse("2026-03-26T10:15:30Z"))));
    }

    @Test
    void keepsPersistedTaskWhenReadyPublishFails() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiReadyTaskPublisher readyPublisher = mock(ApiReadyTaskPublisher.class);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        ImmediateTaskDispatcher dispatcher = new ImmediateTaskDispatcher(repository, readyPublisher, clock, meterRegistry);
        StoredTaskRecord createdTask = storedTask(42L, TaskStatus.QUEUED, null, Instant.parse("2026-03-26T10:15:30Z"), null, null, null);

        when(repository.isDueNow(42L)).thenReturn(true);
        org.mockito.Mockito.doThrow(new IllegalStateException("publish failed"))
                .when(readyPublisher)
                .publish(argThat(message -> true));

        assertThat(dispatcher.dispatchIfDueNow(createdTask)).isEqualTo(createdTask);
        assertThat(meterRegistry.counter("tasks.api.publish.failure", "type", "ready_task").count()).isEqualTo(1.0);
        verify(repository, never()).markDispatched(42L);
    }

    @Test
    void throwsWhenDispatchUpdateFailsAfterReadyPublish() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ImmediateTaskDispatcher dispatcher = new ImmediateTaskDispatcher(repository, mock(ApiReadyTaskPublisher.class), clock, new SimpleMeterRegistry());
        StoredTaskRecord createdTask = storedTask(42L, TaskStatus.QUEUED, null, Instant.parse("2026-03-26T10:15:30Z"), null, null, null);

        when(repository.isDueNow(42L)).thenReturn(true);
        when(repository.markDispatched(42L)).thenReturn(Optional.empty());
        when(repository.findById(42L)).thenReturn(Optional.of(createdTask));

        assertThatThrownBy(() -> dispatcher.dispatchIfDueNow(createdTask))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("dispatched_at update failed");
    }

    @Test
    void returnsCancelledRepresentationWhenTaskIsCancelledAfterReadyPublishBeforeDispatchMark() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiReadyTaskPublisher readyPublisher = mock(ApiReadyTaskPublisher.class);
        ImmediateTaskDispatcher dispatcher = new ImmediateTaskDispatcher(repository, readyPublisher, clock, new SimpleMeterRegistry());
        StoredTaskRecord createdTask = storedTask(42L, TaskStatus.QUEUED, null, Instant.parse("2026-03-26T10:15:30Z"), null, null, null);
        StoredTaskRecord cancelledTask = storedTask(
                42L,
                TaskStatus.DEAD,
                null,
                Instant.parse("2026-03-26T10:15:30Z"),
                null,
                DeadReason.CANCELLED,
                Instant.parse("2026-03-26T10:16:30Z"));

        when(repository.isDueNow(42L)).thenReturn(true);
        when(repository.markDispatched(42L)).thenReturn(Optional.empty());
        when(repository.findById(42L)).thenReturn(Optional.of(cancelledTask));

        assertThat(dispatcher.dispatchIfDueNow(createdTask)).isEqualTo(cancelledTask);
    }

    private StoredTaskRecord storedTask(
            long id,
            TaskStatus status,
            Instant requestedScheduledTime,
            Instant scheduledTime,
            Instant dispatchedAt,
            DeadReason deadReason,
            Instant finishedAt) throws Exception {

        Instant createdAt = Instant.parse("2026-03-26T10:15:30Z");
        return new StoredTaskRecord(
                id,
                status,
                "sleep",
                objectMapper.readTree("{\"durationMs\":5000}"),
                null,
                0,
                5,
                requestedScheduledTime,
                scheduledTime,
                dispatchedAt,
                null,
                null,
                null,
                null,
                deadReason,
                "idem-123",
                "corr-existing",
                createdAt,
                createdAt,
                null,
                finishedAt);
    }
}
