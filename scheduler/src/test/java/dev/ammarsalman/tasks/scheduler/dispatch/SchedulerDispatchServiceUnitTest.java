package dev.ammarsalman.tasks.scheduler.dispatch;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.observability.MetricNames;
import dev.ammarsalman.tasks.scheduler.config.SchedulerProperties;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerReadyTaskPublisher;
import dev.ammarsalman.tasks.scheduler.metrics.SchedulerMetrics;
import dev.ammarsalman.tasks.scheduler.repository.DispatchableTaskRecord;
import dev.ammarsalman.tasks.scheduler.repository.TaskDispatchRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;

class SchedulerDispatchServiceUnitTest {

    private final Clock clock = Clock.fixed(Instant.parse("2026-04-03T10:15:30Z"), ZoneOffset.UTC);

    @Test
    void dispatchDueTasksPublishesClaimedRowsUntilNoDueTasksRemain() {
        TaskDispatchRepository repository = mock(TaskDispatchRepository.class);
        SchedulerReadyTaskPublisher publisher = mock(SchedulerReadyTaskPublisher.class);
        SchedulerDispatchService service = new SchedulerDispatchService(repository, publisher, schedulerProperties(2), schedulerMetrics(), clock);

        DispatchableTaskRecord first = task(1L, TaskStatus.QUEUED, Instant.parse("2026-04-03T10:00:00Z"), "corr-1");
        DispatchableTaskRecord second = task(2L, TaskStatus.RETRYING, Instant.parse("2026-04-03T10:01:00Z"), "corr-2");
        DispatchableTaskRecord third = task(3L, TaskStatus.QUEUED, Instant.parse("2026-04-03T10:02:00Z"), "corr-3");

        when(repository.claimDueTasks(2))
                .thenReturn(List.of(first, second))
                .thenReturn(List.of(third))
                .thenReturn(List.of());
        when(repository.findById(1L)).thenReturn(Optional.of(first));
        when(repository.findById(2L)).thenReturn(Optional.of(second));
        when(repository.findById(3L)).thenReturn(Optional.of(third));

        assertThat(service.dispatchDueTasks()).isEqualTo(3);

        InOrder inOrder = inOrder(repository, publisher);
        inOrder.verify(repository).claimDueTasks(2);
        inOrder.verify(repository).findById(1L);
        inOrder.verify(publisher).publish(any());
        inOrder.verify(repository).findById(2L);
        inOrder.verify(publisher).publish(any());
        inOrder.verify(repository).claimDueTasks(2);
        inOrder.verify(repository).findById(3L);
        inOrder.verify(publisher).publish(any());
        inOrder.verify(repository).claimDueTasks(2);
    }

    @Test
    void dispatchDueTasksRemainsModeNeutralInKafkaOnlyB2() {
        TaskDispatchRepository repository = mock(TaskDispatchRepository.class);
        SchedulerReadyTaskPublisher publisher = mock(SchedulerReadyTaskPublisher.class);
        SchedulerDispatchService service = new SchedulerDispatchService(repository, publisher, schedulerProperties(2, ExecutionMode.KAFKA_ONLY_B2), schedulerMetrics(), clock);

        DispatchableTaskRecord task = task(1L, TaskStatus.QUEUED, Instant.parse("2026-04-03T10:00:00Z"), "corr-1");

        when(repository.claimDueTasks(2)).thenReturn(List.of(task), List.of());
        when(repository.findById(1L)).thenReturn(Optional.of(task));

        assertThat(service.dispatchDueTasks()).isEqualTo(1);
        verify(publisher).publish(any());
    }

    @Test
    void dispatchDueTasksRecordsClaimAndPublishMetrics() {
        TaskDispatchRepository repository = mock(TaskDispatchRepository.class);
        SchedulerReadyTaskPublisher publisher = mock(SchedulerReadyTaskPublisher.class);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        SchedulerDispatchService service = new SchedulerDispatchService(
                repository,
                publisher,
                schedulerProperties(10),
                new SchedulerMetrics(meterRegistry),
                clock);

        DispatchableTaskRecord task = task(1L, TaskStatus.QUEUED, Instant.parse("2026-04-03T10:00:00Z"), "corr-1");
        when(repository.claimDueTasks(10)).thenReturn(List.of(task), List.of());
        when(repository.findById(1L)).thenReturn(Optional.of(task));

        assertThat(service.dispatchDueTasks()).isEqualTo(1);

        assertThat(meterRegistry.counter(MetricNames.SCHEDULER_CLAIMED_TOTAL).count()).isEqualTo(1.0);
        assertThat(meterRegistry.counter(MetricNames.SCHEDULER_READY_PUBLISHED_TOTAL).count()).isEqualTo(1.0);
        assertThat(meterRegistry.find("tasks.scheduler.claim.publish.gap").timer()).isNull();
    }

    @Test
    void dispatchDueTasksSkipsCancelledTaskAfterAuthoritativeRecheck() {
        TaskDispatchRepository repository = mock(TaskDispatchRepository.class);
        SchedulerReadyTaskPublisher publisher = mock(SchedulerReadyTaskPublisher.class);
        SchedulerDispatchService service = new SchedulerDispatchService(repository, publisher, schedulerProperties(10), schedulerMetrics(), clock);

        DispatchableTaskRecord claimed = task(1L, TaskStatus.QUEUED, Instant.parse("2026-04-03T10:00:00Z"), "corr-1");
        DispatchableTaskRecord cancelled = new DispatchableTaskRecord(
                1L,
                TaskStatus.DEAD,
                "sleep",
                Instant.parse("2026-04-03T10:00:00Z"),
                null,
                DeadReason.CANCELLED,
                "corr-1");

        when(repository.claimDueTasks(10)).thenReturn(List.of(claimed), List.of());
        when(repository.findById(1L)).thenReturn(Optional.of(cancelled));

        assertThat(service.dispatchDueTasks()).isZero();
        verify(publisher, never()).publish(any());
    }

    @Test
    void dispatchDueTasksThrowsWhenCancelledTaskDidNotClearClaimMarker() {
        TaskDispatchRepository repository = mock(TaskDispatchRepository.class);
        SchedulerReadyTaskPublisher publisher = mock(SchedulerReadyTaskPublisher.class);
        SchedulerDispatchService service = new SchedulerDispatchService(repository, publisher, schedulerProperties(10), schedulerMetrics(), clock);

        DispatchableTaskRecord claimed = task(1L, TaskStatus.QUEUED, Instant.parse("2026-04-03T10:00:00Z"), "corr-1");
        DispatchableTaskRecord cancelledWithoutClearingMarker = new DispatchableTaskRecord(
                1L,
                TaskStatus.DEAD,
                "sleep",
                Instant.parse("2026-04-03T10:00:00Z"),
                claimed.dispatchedAt(),
                DeadReason.CANCELLED,
                "corr-1");

        when(repository.claimDueTasks(10)).thenReturn(List.of(claimed));
        when(repository.findById(1L)).thenReturn(Optional.of(cancelledWithoutClearingMarker));

        assertThatThrownBy(service::dispatchDueTasks)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Claim marker mismatch before publish");
        verify(publisher, never()).publish(any());
    }

    @Test
    void dispatchDueTasksStopsCurrentRunWhenPublishFails() {
        TaskDispatchRepository repository = mock(TaskDispatchRepository.class);
        SchedulerReadyTaskPublisher publisher = mock(SchedulerReadyTaskPublisher.class);
        SchedulerDispatchService service = new SchedulerDispatchService(repository, publisher, schedulerProperties(10), schedulerMetrics(), clock);

        DispatchableTaskRecord first = task(1L, TaskStatus.QUEUED, Instant.parse("2026-04-03T10:00:00Z"), "corr-1");
        DispatchableTaskRecord second = task(2L, TaskStatus.QUEUED, Instant.parse("2026-04-03T10:01:00Z"), "corr-2");

        when(repository.claimDueTasks(10)).thenReturn(List.of(first, second));
        when(repository.findById(1L)).thenReturn(Optional.of(first));
        when(repository.findById(2L)).thenReturn(Optional.of(second));
        org.mockito.Mockito.doThrow(new IllegalStateException("publish failed"))
                .when(publisher)
                .publish(any());

        assertThatThrownBy(service::dispatchDueTasks)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("publish failed");

        verify(repository, times(1)).claimDueTasks(10);
        verify(repository, never()).findById(2L);
    }

    @Test
    void dispatchDueTasksThrowsWhenClaimMarkerNoLongerMatches() {
        TaskDispatchRepository repository = mock(TaskDispatchRepository.class);
        SchedulerReadyTaskPublisher publisher = mock(SchedulerReadyTaskPublisher.class);
        SchedulerDispatchService service = new SchedulerDispatchService(repository, publisher, schedulerProperties(10), schedulerMetrics(), clock);

        DispatchableTaskRecord claimed = task(1L, TaskStatus.QUEUED, Instant.parse("2026-04-03T10:00:00Z"), "corr-1");
        DispatchableTaskRecord mismatched = new DispatchableTaskRecord(
                1L,
                TaskStatus.QUEUED,
                "sleep",
                Instant.parse("2026-04-03T10:00:00Z"),
                claimed.dispatchedAt().plusSeconds(5),
                null,
                "corr-1");

        when(repository.claimDueTasks(10)).thenReturn(List.of(claimed));
        when(repository.findById(1L)).thenReturn(Optional.of(mismatched));

        assertThatThrownBy(service::dispatchDueTasks)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("Claim marker mismatch before publish");
        verify(publisher, never()).publish(any());
    }

    private SchedulerProperties schedulerProperties(int claimBatchSize) {
        return schedulerProperties(claimBatchSize, ExecutionMode.HYBRID_LEASED);
    }

    private SchedulerMetrics schedulerMetrics() {
        return new SchedulerMetrics(new SimpleMeterRegistry());
    }

    private SchedulerProperties schedulerProperties(int claimBatchSize, ExecutionMode mode) {
        SchedulerProperties properties = new SchedulerProperties();
        properties.setMode(mode);
        properties.setClaimBatchSize(claimBatchSize);
        properties.setDispatchIntervalSeconds(5);
        properties.setDispatchTimeoutSeconds(60);
        properties.setReaperIntervalSeconds(10);
        return properties;
    }

    private DispatchableTaskRecord task(long id, TaskStatus status, Instant scheduledTime, String correlationId) {
        return new DispatchableTaskRecord(
                id,
                status,
                "sleep",
                scheduledTime,
                Instant.parse("2026-04-03T10:15:00Z").plusSeconds(id),
                null,
                correlationId);
    }
}
