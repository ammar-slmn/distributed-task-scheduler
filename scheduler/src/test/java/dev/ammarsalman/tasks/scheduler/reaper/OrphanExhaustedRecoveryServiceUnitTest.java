package dev.ammarsalman.tasks.scheduler.reaper;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.message.TaskDlqMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import dev.ammarsalman.tasks.scheduler.config.SchedulerProperties;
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

class OrphanExhaustedRecoveryServiceUnitTest {

    private final Clock clock = Clock.fixed(Instant.parse("2026-04-09T12:00:00Z"), ZoneOffset.UTC);

    @Test
    void recoverOrphanExhaustedPublishesDeadSideEffectsAndClearsPendingMarker() {
        ReaperRecoveryRepository repository = mock(ReaperRecoveryRepository.class);
        SchedulerTaskEventPublisher eventPublisher = mock(SchedulerTaskEventPublisher.class);
        SchedulerTaskDlqPublisher dlqPublisher = mock(SchedulerTaskDlqPublisher.class);
        OrphanExhaustedRecoveryService service = new OrphanExhaustedRecoveryService(repository, eventPublisher, dlqPublisher, schedulerProperties(), schedulerMetrics(), clock);

        ReaperRecoverableTaskRecord candidate = orphanDeadCandidate(10L, null);
        ReaperRecoverableTaskRecord dead = orphanDeadCandidate(10L, clock.instant());

        when(repository.findPendingOrphanExhaustedDeadSideEffects(2)).thenReturn(List.of(), List.of());
        when(repository.findOrphanExhaustedCandidates(2)).thenReturn(List.of(candidate), List.of());
        when(repository.recoverOrphanExhaustedToDead(10L, "retry budget exhausted without active lease")).thenReturn(Optional.of(dead));
        when(repository.clearPendingDeadSideEffects(10L, DeadReason.MAX_RETRIES_EXHAUSTED_NO_ACTIVE_LEASE)).thenReturn(true);

        service.recoverOrphanExhausted();

        verify(eventPublisher).publish(any(TaskEventMessage.class));
        verify(dlqPublisher).publish(any(TaskDlqMessage.class));
        verify(repository).clearPendingDeadSideEffects(10L, DeadReason.MAX_RETRIES_EXHAUSTED_NO_ACTIVE_LEASE);
    }

    @Test
    void recoverOrphanExhaustedStopsCurrentRunWhenDeadSideEffectPublishFails() {
        ReaperRecoveryRepository repository = mock(ReaperRecoveryRepository.class);
        SchedulerTaskEventPublisher eventPublisher = mock(SchedulerTaskEventPublisher.class);
        SchedulerTaskDlqPublisher dlqPublisher = mock(SchedulerTaskDlqPublisher.class);
        OrphanExhaustedRecoveryService service = new OrphanExhaustedRecoveryService(repository, eventPublisher, dlqPublisher, schedulerProperties(), schedulerMetrics(), clock);

        ReaperRecoverableTaskRecord dead = orphanDeadCandidate(11L, clock.instant());

        when(repository.findPendingOrphanExhaustedDeadSideEffects(2)).thenReturn(List.of(dead));
        org.mockito.Mockito.doThrow(new IllegalStateException("event publish failed")).when(eventPublisher).publish(any());

        assertThatThrownBy(service::recoverOrphanExhausted)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("event publish failed");

        verify(repository, never()).clearPendingDeadSideEffects(11L, DeadReason.MAX_RETRIES_EXHAUSTED_NO_ACTIVE_LEASE);
    }

    @Test
    void recoverOrphanExhaustedSkipsCandidatesThatLoseAuthority() {
        ReaperRecoveryRepository repository = mock(ReaperRecoveryRepository.class);
        SchedulerTaskEventPublisher eventPublisher = mock(SchedulerTaskEventPublisher.class);
        SchedulerTaskDlqPublisher dlqPublisher = mock(SchedulerTaskDlqPublisher.class);
        OrphanExhaustedRecoveryService service = new OrphanExhaustedRecoveryService(repository, eventPublisher, dlqPublisher, schedulerProperties(), schedulerMetrics(), clock);

        ReaperRecoverableTaskRecord candidate = orphanDeadCandidate(12L, null);

        when(repository.findPendingOrphanExhaustedDeadSideEffects(2)).thenReturn(List.of(), List.of());
        when(repository.findOrphanExhaustedCandidates(2)).thenReturn(List.of(candidate), List.of());
        when(repository.recoverOrphanExhaustedToDead(12L, "retry budget exhausted without active lease")).thenReturn(Optional.empty());

        service.recoverOrphanExhausted();

        verify(eventPublisher, never()).publish(any());
        verify(dlqPublisher, never()).publish(any());
    }

    @Test
    void recoverOrphanExhaustedDoesNotPublishSideEffectsWhenCancellationWinsDeadTransitionRace() {
        ReaperRecoveryRepository repository = mock(ReaperRecoveryRepository.class);
        SchedulerTaskEventPublisher eventPublisher = mock(SchedulerTaskEventPublisher.class);
        SchedulerTaskDlqPublisher dlqPublisher = mock(SchedulerTaskDlqPublisher.class);
        OrphanExhaustedRecoveryService service = new OrphanExhaustedRecoveryService(repository, eventPublisher, dlqPublisher, schedulerProperties(), schedulerMetrics(), clock);

        ReaperRecoverableTaskRecord candidate = orphanDeadCandidate(13L, null);

        when(repository.findPendingOrphanExhaustedDeadSideEffects(2)).thenReturn(List.of(), List.of());
        when(repository.findOrphanExhaustedCandidates(2)).thenReturn(List.of(candidate), List.of());
        when(repository.recoverOrphanExhaustedToDead(13L, "retry budget exhausted without active lease")).thenReturn(Optional.empty());

        service.recoverOrphanExhausted();

        verify(eventPublisher, never()).publish(any());
        verify(dlqPublisher, never()).publish(any());
    }

    private SchedulerProperties schedulerProperties() {
        SchedulerProperties properties = new SchedulerProperties();
        properties.setMode(ExecutionMode.HYBRID_LEASED);
        properties.setClaimBatchSize(2);
        properties.setDispatchIntervalSeconds(5);
        properties.setDispatchTimeoutSeconds(60);
        properties.setReaperIntervalSeconds(10);
        return properties;
    }

    private SchedulerMetrics schedulerMetrics() {
        return new SchedulerMetrics(new SimpleMeterRegistry());
    }

    private ReaperRecoverableTaskRecord orphanDeadCandidate(long id, Instant pendingAt) {
        return new ReaperRecoverableTaskRecord(
                id,
                TaskStatus.DEAD,
                "sleep",
                5,
                5,
                clock.instant().minusSeconds(30),
                null,
                null,
                null,
                "retry budget exhausted without active lease",
                DeadReason.MAX_RETRIES_EXHAUSTED_NO_ACTIVE_LEASE,
                "corr-" + id,
                pendingAt,
                clock.instant(),
                true);
    }
}
