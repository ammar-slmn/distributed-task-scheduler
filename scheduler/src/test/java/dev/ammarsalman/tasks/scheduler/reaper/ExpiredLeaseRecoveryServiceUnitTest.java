package dev.ammarsalman.tasks.scheduler.reaper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.EventType;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import dev.ammarsalman.tasks.common.observability.MetricNames;
import dev.ammarsalman.tasks.common.observability.MetricTags;
import dev.ammarsalman.tasks.common.retry.RetryBackoffCalculator;
import dev.ammarsalman.tasks.scheduler.config.SchedulerProperties;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerReadyTaskPublisher;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerTaskDlqPublisher;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerTaskEventPublisher;
import dev.ammarsalman.tasks.scheduler.metrics.SchedulerMetrics;
import dev.ammarsalman.tasks.scheduler.repository.ReaperRecoverableTaskRecord;
import dev.ammarsalman.tasks.scheduler.repository.ReaperRecoveryRepository;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

class ExpiredLeaseRecoveryServiceUnitTest {

    private final Clock clock = Clock.fixed(Instant.parse("2026-04-09T12:00:00Z"), ZoneOffset.UTC);

    @Test
    void recoverExpiredLeasesTransitionsBelowLimitTaskToRetryingWithoutImmediatePublishWhenStillFuture() {
        ReaperRecoveryRepository repository = mock(ReaperRecoveryRepository.class);
        SchedulerReadyTaskPublisher readyPublisher = mock(SchedulerReadyTaskPublisher.class);
        SchedulerTaskEventPublisher eventPublisher = mock(SchedulerTaskEventPublisher.class);
        SchedulerTaskDlqPublisher dlqPublisher = mock(SchedulerTaskDlqPublisher.class);
        ExpiredLeaseRecoveryService service = new ExpiredLeaseRecoveryService(
                repository,
                readyPublisher,
                eventPublisher,
                dlqPublisher,
                retryBackoffCalculator(),
                schedulerProperties(),
                schedulerMetrics(),
                clock);

        ReaperRecoverableTaskRecord candidate = retryCandidate(1L, 1, false);
        ReaperRecoverableTaskRecord recovered = retryingTask(1L, 1, false);

        when(repository.findPendingExpiredLeaseDeadSideEffects(2)).thenReturn(List.of(), List.of());
        when(repository.findExpiredLeaseRetryCandidates(2)).thenReturn(List.of(candidate), List.of());
        when(repository.recoverExpiredLeaseToRetrying(1L, 1000L, "lease expired before completion")).thenReturn(Optional.of(recovered));
        when(repository.findExpiredLeaseDeadCandidates(2)).thenReturn(List.of(), List.of());

        service.recoverExpiredLeases();

        verify(repository).recoverExpiredLeaseToRetrying(1L, 1000L, "lease expired before completion");
        verify(readyPublisher, never()).publish(any());

        ArgumentCaptor<TaskEventMessage> eventCaptor = ArgumentCaptor.forClass(TaskEventMessage.class);
        verify(eventPublisher).publish(eventCaptor.capture());
        assertThat(eventCaptor.getValue().eventType()).isEqualTo(EventType.TASK_RETRYING);
    }

    @Test
    void recoverExpiredLeasesStopsCurrentRunWhenImmediateRetryPublishFails() {
        ReaperRecoveryRepository repository = mock(ReaperRecoveryRepository.class);
        SchedulerReadyTaskPublisher readyPublisher = mock(SchedulerReadyTaskPublisher.class);
        SchedulerTaskEventPublisher eventPublisher = mock(SchedulerTaskEventPublisher.class);
        SchedulerTaskDlqPublisher dlqPublisher = mock(SchedulerTaskDlqPublisher.class);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        ExpiredLeaseRecoveryService service = new ExpiredLeaseRecoveryService(
                repository,
                readyPublisher,
                eventPublisher,
                dlqPublisher,
                retryBackoffCalculator(),
                schedulerProperties(),
                new SchedulerMetrics(meterRegistry),
                clock);

        ReaperRecoverableTaskRecord candidate = retryCandidate(2L, 1, true);
        ReaperRecoverableTaskRecord recovered = retryingTask(2L, 1, true);

        when(repository.findPendingExpiredLeaseDeadSideEffects(2)).thenReturn(List.of());
        when(repository.findExpiredLeaseRetryCandidates(2)).thenReturn(List.of(candidate));
        when(repository.recoverExpiredLeaseToRetrying(2L, 1000L, "lease expired before completion")).thenReturn(Optional.of(recovered));
        org.mockito.Mockito.doThrow(new IllegalStateException("ready publish failed")).when(readyPublisher).publish(any());

        assertThatThrownBy(service::recoverExpiredLeases)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("ready publish failed");

        assertThat(meterRegistry.find(MetricNames.SCHEDULER_READY_PUBLISH_FAILED_TOTAL).counter().count()).isEqualTo(1.0);
        assertThat(meterRegistry.find(MetricNames.SCHEDULER_READY_PUBLISHED_TOTAL).counter()).isNull();
        assertThat(meterRegistry.find(MetricNames.REAPER_RECOVERED_TOTAL)
                .tag(MetricTags.REASON, "expired_lease")
                .counter()
                .count()).isEqualTo(1.0);
        assertThat(meterRegistry.find(MetricNames.TASKS_RETRY_SCHEDULED_TOTAL)
                .tag(MetricTags.REASON, "expired_lease")
                .counter()
                .count()).isEqualTo(1.0);
        assertThat(meterRegistry.find(MetricNames.REAPER_RECOVERY_LATENCY_MS)
                .tag(MetricTags.REASON, "expired_lease")
                .summary()
                .count()).isEqualTo(1L);
        verify(repository, never()).findExpiredLeaseDeadCandidates(any(Integer.class));
    }

    @Test
    void recoverExpiredLeasesCountsImmediateRetryReadyPublishWhenItSucceeds() {
        ReaperRecoveryRepository repository = mock(ReaperRecoveryRepository.class);
        SchedulerReadyTaskPublisher readyPublisher = mock(SchedulerReadyTaskPublisher.class);
        SchedulerTaskEventPublisher eventPublisher = mock(SchedulerTaskEventPublisher.class);
        SchedulerTaskDlqPublisher dlqPublisher = mock(SchedulerTaskDlqPublisher.class);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        ExpiredLeaseRecoveryService service = new ExpiredLeaseRecoveryService(
                repository,
                readyPublisher,
                eventPublisher,
                dlqPublisher,
                retryBackoffCalculator(),
                schedulerProperties(),
                new SchedulerMetrics(meterRegistry),
                clock);

        ReaperRecoverableTaskRecord candidate = retryCandidate(5L, 1, true);
        ReaperRecoverableTaskRecord recovered = retryingTask(5L, 1, true);

        when(repository.findPendingExpiredLeaseDeadSideEffects(2)).thenReturn(List.of(), List.of());
        when(repository.findExpiredLeaseRetryCandidates(2)).thenReturn(List.of(candidate), List.of());
        when(repository.recoverExpiredLeaseToRetrying(5L, 1000L, "lease expired before completion")).thenReturn(Optional.of(recovered));
        when(repository.findExpiredLeaseDeadCandidates(2)).thenReturn(List.of(), List.of());

        service.recoverExpiredLeases();

        verify(readyPublisher).publish(any());
        assertThat(meterRegistry.find(MetricNames.SCHEDULER_READY_PUBLISHED_TOTAL).counter().count()).isEqualTo(1.0);
    }

    @Test
    void recoverExpiredLeasesPublishesDeadSideEffectsAndClearsPendingMarker() {
        ReaperRecoveryRepository repository = mock(ReaperRecoveryRepository.class);
        SchedulerReadyTaskPublisher readyPublisher = mock(SchedulerReadyTaskPublisher.class);
        SchedulerTaskEventPublisher eventPublisher = mock(SchedulerTaskEventPublisher.class);
        SchedulerTaskDlqPublisher dlqPublisher = mock(SchedulerTaskDlqPublisher.class);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        ExpiredLeaseRecoveryService service = new ExpiredLeaseRecoveryService(
                repository,
                readyPublisher,
                eventPublisher,
                dlqPublisher,
                retryBackoffCalculator(),
                schedulerProperties(),
                new SchedulerMetrics(meterRegistry),
                clock);

        ReaperRecoverableTaskRecord candidate = expiredDeadCandidate(3L, 5);
        ReaperRecoverableTaskRecord dead = deadCandidate(3L, 5, Instant.parse("2026-04-09T12:00:00Z"));

        when(repository.findPendingExpiredLeaseDeadSideEffects(2)).thenReturn(List.of(), List.of());
        when(repository.findExpiredLeaseRetryCandidates(2)).thenReturn(List.of(), List.of());
        when(repository.findExpiredLeaseDeadCandidates(2)).thenReturn(List.of(candidate), List.of());
        when(repository.recoverExpiredLeaseToDead(3L, "lease expired before completion")).thenReturn(Optional.of(dead));
        when(repository.clearPendingDeadSideEffects(3L, DeadReason.LEASE_EXPIRED_MAX_RETRIES)).thenReturn(true);

        service.recoverExpiredLeases();

        verify(eventPublisher).publish(any(TaskEventMessage.class));
        verify(dlqPublisher).publish(any(dev.ammarsalman.tasks.common.message.TaskDlqMessage.class));
        verify(repository).clearPendingDeadSideEffects(3L, DeadReason.LEASE_EXPIRED_MAX_RETRIES);
        verify(readyPublisher, never()).publish(any());
        assertThat(meterRegistry.find(MetricNames.REAPER_RECOVERY_LATENCY_MS)
                .tag(MetricTags.REASON, "lease_expired_max_retries")
                .summary()
                .count()).isEqualTo(1L);
    }

    @Test
    void recoverExpiredLeasesReplaysPendingDeadSideEffectsAndStopsWhenPublishFails() {
        ReaperRecoveryRepository repository = mock(ReaperRecoveryRepository.class);
        SchedulerReadyTaskPublisher readyPublisher = mock(SchedulerReadyTaskPublisher.class);
        SchedulerTaskEventPublisher eventPublisher = mock(SchedulerTaskEventPublisher.class);
        SchedulerTaskDlqPublisher dlqPublisher = mock(SchedulerTaskDlqPublisher.class);
        ExpiredLeaseRecoveryService service = new ExpiredLeaseRecoveryService(
                repository,
                readyPublisher,
                eventPublisher,
                dlqPublisher,
                retryBackoffCalculator(),
                schedulerProperties(),
                schedulerMetrics(),
                clock);

        ReaperRecoverableTaskRecord pendingDead = deadCandidate(4L, 5, Instant.parse("2026-04-09T11:59:55Z"));

        when(repository.findPendingExpiredLeaseDeadSideEffects(2)).thenReturn(List.of(pendingDead));
        org.mockito.Mockito.doThrow(new IllegalStateException("event publish failed")).when(eventPublisher).publish(any());

        assertThatThrownBy(service::recoverExpiredLeases)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("event publish failed");

        verify(repository, never()).clearPendingDeadSideEffects(4L, DeadReason.LEASE_EXPIRED_MAX_RETRIES);
        verify(readyPublisher, never()).publish(any());
    }

    private SchedulerProperties schedulerProperties() {
        SchedulerProperties properties = new SchedulerProperties();
        properties.setMode(ExecutionMode.HYBRID_LEASED);
        properties.setClaimBatchSize(2);
        properties.setDispatchIntervalSeconds(5);
        properties.setDispatchTimeoutSeconds(60);
        properties.setReaperIntervalSeconds(10);
        properties.getRetry().setBackoffBaseMs(1000);
        properties.getRetry().setBackoffMultiplier(2.0);
        properties.getRetry().setBackoffMaxMs(60000);
        properties.getRetry().setBackoffJitterEnabled(false);
        return properties;
    }

    private RetryBackoffCalculator retryBackoffCalculator() {
        return new RetryBackoffCalculator(schedulerProperties().getRetry());
    }

    private SchedulerMetrics schedulerMetrics() {
        return new SchedulerMetrics(new SimpleMeterRegistry());
    }

    private ReaperRecoverableTaskRecord retryCandidate(long id, int attempts, boolean dueNow) {
        return new ReaperRecoverableTaskRecord(
                id,
                TaskStatus.RUNNING,
                "sleep",
                attempts,
                5,
                clock.instant().minusSeconds(30),
                "worker-1",
                clock.instant().minusSeconds(5),
                clock.instant().minusSeconds(5),
                "lease expired before completion",
                null,
                "corr-" + id,
                null,
                null,
                dueNow);
    }

    private ReaperRecoverableTaskRecord retryingTask(long id, int attempts, boolean dueNow) {
        return new ReaperRecoverableTaskRecord(
                id,
                TaskStatus.RETRYING,
                "sleep",
                attempts,
                5,
                clock.instant().plusSeconds(dueNow ? 0 : 1),
                null,
                null,
                null,
                "lease expired before completion",
                null,
                "corr-" + id,
                null,
                null,
                dueNow);
    }

    private ReaperRecoverableTaskRecord deadCandidate(long id, int attempts, Instant pendingAt) {
        return new ReaperRecoverableTaskRecord(
                id,
                TaskStatus.DEAD,
                "sleep",
                attempts,
                5,
                clock.instant().minusSeconds(30),
                null,
                null,
                null,
                "lease expired before completion",
                DeadReason.LEASE_EXPIRED_MAX_RETRIES,
                "corr-" + id,
                pendingAt,
                clock.instant(),
                true);
    }

    private ReaperRecoverableTaskRecord expiredDeadCandidate(long id, int attempts) {
        return new ReaperRecoverableTaskRecord(
                id,
                TaskStatus.RUNNING,
                "sleep",
                attempts,
                5,
                clock.instant().minusSeconds(30),
                "worker-1",
                clock.instant().minusSeconds(5),
                clock.instant().minusSeconds(5),
                "lease expired before completion",
                null,
                "corr-" + id,
                null,
                null,
                true);
    }
}
