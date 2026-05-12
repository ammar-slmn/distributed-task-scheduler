package dev.ammarsalman.tasks.api.service;

import static dev.ammarsalman.tasks.api.support.ApiServiceTestSupport.fixedClock;
import static dev.ammarsalman.tasks.api.support.ApiServiceTestSupport.apiProperties;
import static dev.ammarsalman.tasks.api.support.ApiServiceTestSupport.newApiMetrics;
import static dev.ammarsalman.tasks.api.support.ApiServiceTestSupport.storedTaskRecord;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.ammarsalman.tasks.api.kafka.ApiReadyTaskPublisher;
import dev.ammarsalman.tasks.api.metrics.ApiMetrics;
import dev.ammarsalman.tasks.api.repository.StoredTaskRecord;
import dev.ammarsalman.tasks.api.repository.TaskRecordRepository;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.observability.MetricNames;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class ImmediateTaskDispatcherUnitTest {

    private final Clock clock = fixedClock();

    @Test
    void returnsStoredTaskWhenTaskIsNotDueNow() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiReadyTaskPublisher readyPublisher = mock(ApiReadyTaskPublisher.class);
        ImmediateTaskDispatcher dispatcher = new ImmediateTaskDispatcher(repository, readyPublisher, clock, apiProperties(), newApiMetrics());
        StoredTaskRecord createdTask = storedTaskRecord().build();

        when(repository.isDueNow(42L)).thenReturn(false);

        assertThat(dispatcher.dispatchIfDueNow(createdTask)).isEqualTo(createdTask);
        verify(readyPublisher, never()).publish(argThat(message -> true));
        verify(repository, never()).markDispatched(42L);
    }

    @Test
    void publishesReadyTaskAndMarksDispatchedForImmediateTasks() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiReadyTaskPublisher readyPublisher = mock(ApiReadyTaskPublisher.class);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        ImmediateTaskDispatcher dispatcher = new ImmediateTaskDispatcher(
                repository, readyPublisher, clock, apiProperties(), new ApiMetrics(meterRegistry));
        StoredTaskRecord createdTask = storedTaskRecord().build();
        StoredTaskRecord dispatchedTask = storedTaskRecord().withDispatchedAt(Instant.parse("2026-03-26T10:15:30Z")).build();

        when(repository.isDueNow(42L)).thenReturn(true);
        when(repository.markDispatched(42L)).thenReturn(Optional.of(dispatchedTask));

        assertThat(dispatcher.dispatchIfDueNow(createdTask)).isEqualTo(dispatchedTask);
        verify(readyPublisher).publish(argThat(message -> message.taskId() == 42L
                && message.taskType().equals("sleep")
                && message.correlationId().equals("corr-existing")
                && message.publishedAt().equals(Instant.parse("2026-03-26T10:15:30Z"))));
        assertThat(meterRegistry.find(MetricNames.API_READY_PUBLISHED_TOTAL).counter().count()).isEqualTo(1.0);
    }

    @Test
    void keepsPersistedTaskWhenReadyPublishFails() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiReadyTaskPublisher readyPublisher = mock(ApiReadyTaskPublisher.class);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        ImmediateTaskDispatcher dispatcher = new ImmediateTaskDispatcher(
                repository, readyPublisher, clock, apiProperties(), new ApiMetrics(meterRegistry));
        StoredTaskRecord createdTask = storedTaskRecord().build();

        when(repository.isDueNow(42L)).thenReturn(true);
        org.mockito.Mockito.doThrow(new IllegalStateException("publish failed"))
                .when(readyPublisher)
                .publish(argThat(message -> true));

        assertThat(dispatcher.dispatchIfDueNow(createdTask)).isEqualTo(createdTask);
        verify(repository, never()).markDispatched(42L);
        assertThat(meterRegistry.find(MetricNames.API_READY_PUBLISH_FAILED_TOTAL).counter().count()).isEqualTo(1.0);
    }

    @Test
    void throwsWhenDispatchUpdateFailsAndTaskStillHasNoDispatchMarker() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ImmediateTaskDispatcher dispatcher = new ImmediateTaskDispatcher(
                repository, mock(ApiReadyTaskPublisher.class), clock, apiProperties(), newApiMetrics());
        StoredTaskRecord createdTask = storedTaskRecord().build();

        when(repository.isDueNow(42L)).thenReturn(true);
        when(repository.markDispatched(42L)).thenReturn(Optional.empty());
        when(repository.findById(42L)).thenReturn(Optional.of(createdTask));

        assertThatThrownBy(() -> dispatcher.dispatchIfDueNow(createdTask))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("dispatched_at update failed");
    }

    @Test
    void returnsQueuedRepresentationWhenDispatchMarkerWasWrittenByConcurrentPath() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ImmediateTaskDispatcher dispatcher = new ImmediateTaskDispatcher(
                repository, mock(ApiReadyTaskPublisher.class), clock, apiProperties(), newApiMetrics());
        StoredTaskRecord createdTask = storedTaskRecord().build();
        StoredTaskRecord dispatchedTask = storedTaskRecord()
                .withDispatchedAt(Instant.parse("2026-03-26T10:15:31Z"))
                .build();

        when(repository.isDueNow(42L)).thenReturn(true);
        when(repository.markDispatched(42L)).thenReturn(Optional.empty());
        when(repository.findById(42L)).thenReturn(Optional.of(dispatchedTask));

        assertThat(dispatcher.dispatchIfDueNow(createdTask)).isEqualTo(dispatchedTask);
    }

    @Test
    void returnsCancelledRepresentationWhenTaskIsCancelledAfterReadyPublishBeforeDispatchMark() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiReadyTaskPublisher readyPublisher = mock(ApiReadyTaskPublisher.class);
        ImmediateTaskDispatcher dispatcher = new ImmediateTaskDispatcher(repository, readyPublisher, clock, apiProperties(), newApiMetrics());
        StoredTaskRecord createdTask = storedTaskRecord().build();
        StoredTaskRecord cancelledTask = storedTaskRecord()
                .withStatus(TaskStatus.DEAD)
                .withDeadReason(DeadReason.CANCELLED)
                .withFinishedAt(Instant.parse("2026-03-26T10:16:30Z"))
                .build();

        when(repository.isDueNow(42L)).thenReturn(true);
        when(repository.markDispatched(42L)).thenReturn(Optional.empty());
        when(repository.findById(42L)).thenReturn(Optional.of(cancelledTask));

        assertThat(dispatcher.dispatchIfDueNow(createdTask)).isEqualTo(cancelledTask);
    }

    @Test
    void returnsRunningRepresentationWhenWorkerProgressWinsAfterReadyPublishBeforeDispatchMark() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiReadyTaskPublisher readyPublisher = mock(ApiReadyTaskPublisher.class);
        ImmediateTaskDispatcher dispatcher = new ImmediateTaskDispatcher(repository, readyPublisher, clock, apiProperties(), newApiMetrics());
        StoredTaskRecord createdTask = storedTaskRecord().build();
        StoredTaskRecord runningTask = storedTaskRecord()
                .withStatus(TaskStatus.RUNNING)
                .withLeaseExpiresAt(Instant.parse("2026-03-26T10:16:00Z"))
                .build();

        when(repository.isDueNow(42L)).thenReturn(true);
        when(repository.markDispatched(42L)).thenReturn(Optional.empty());
        when(repository.findById(42L)).thenReturn(Optional.of(runningTask));

        assertThat(dispatcher.dispatchIfDueNow(createdTask)).isEqualTo(runningTask);
    }

    @Test
    void returnsWorkerOwnedDeadRepresentationWhenWorkerProgressWinsAfterReadyPublishBeforeDispatchMark() throws Exception {
        TaskRecordRepository repository = mock(TaskRecordRepository.class);
        ApiReadyTaskPublisher readyPublisher = mock(ApiReadyTaskPublisher.class);
        ImmediateTaskDispatcher dispatcher = new ImmediateTaskDispatcher(repository, readyPublisher, clock, apiProperties(), newApiMetrics());
        StoredTaskRecord createdTask = storedTaskRecord().build();
        StoredTaskRecord deadTask = storedTaskRecord()
                .withStatus(TaskStatus.DEAD)
                .withDeadReason(DeadReason.UNKNOWN)
                .withFinishedAt(Instant.parse("2026-03-26T10:16:30Z"))
                .build();

        when(repository.isDueNow(42L)).thenReturn(true);
        when(repository.markDispatched(42L)).thenReturn(Optional.empty());
        when(repository.findById(42L)).thenReturn(Optional.of(deadTask));

        assertThat(dispatcher.dispatchIfDueNow(createdTask)).isEqualTo(deadTask);
    }
}
