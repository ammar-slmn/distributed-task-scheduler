package dev.ammarsalman.tasks.scheduler.reaper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import dev.ammarsalman.tasks.common.ExecutionMode;
import dev.ammarsalman.tasks.common.observability.MetricNames;
import dev.ammarsalman.tasks.scheduler.config.SchedulerProperties;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerReadyTaskPublisher;
import dev.ammarsalman.tasks.scheduler.metrics.SchedulerMetrics;
import dev.ammarsalman.tasks.scheduler.repository.ReaperRecoveryRepository;
import dev.ammarsalman.tasks.scheduler.repository.StaleDispatchRecoverableTaskRecord;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

class StaleDispatchRecoveryServiceUnitTest {

    private final Clock clock = Clock.fixed(Instant.parse("2026-04-09T12:00:00Z"), ZoneOffset.UTC);

    @Test
    void recoverStaleDispatchesRefreshesAndRepublishesCandidates() {
        ReaperRecoveryRepository repository = mock(ReaperRecoveryRepository.class);
        SchedulerReadyTaskPublisher readyPublisher = mock(SchedulerReadyTaskPublisher.class);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        StaleDispatchRecoveryService service = new StaleDispatchRecoveryService(
                repository, readyPublisher, schedulerProperties(), new SchedulerMetrics(meterRegistry), clock);

        Instant cutoff = clock.instant().minusSeconds(60);
        StaleDispatchRecoverableTaskRecord candidate = new StaleDispatchRecoverableTaskRecord(1L, "sleep", "corr-1", cutoff.minusSeconds(1));
        StaleDispatchRecoverableTaskRecord refreshed = new StaleDispatchRecoverableTaskRecord(1L, "sleep", "corr-1", clock.instant());

        when(repository.findStaleDispatchCandidates(2, cutoff)).thenReturn(List.of(candidate), List.of());
        when(repository.refreshStaleDispatch(1L, cutoff)).thenReturn(Optional.of(refreshed));

        service.recoverStaleDispatches();

        verify(repository).refreshStaleDispatch(1L, cutoff);
        verify(readyPublisher).publish(any());
        assertThat(meterRegistry.find(MetricNames.SCHEDULER_READY_PUBLISHED_TOTAL).counter().count()).isEqualTo(1.0);
        assertThat(meterRegistry.find(MetricNames.SCHEDULER_STALE_DISPATCH_RECOVERED_TOTAL).counter().count()).isEqualTo(1.0);
    }

    @Test
    void recoverStaleDispatchesStopsCurrentRunWhenRepublishFails() {
        ReaperRecoveryRepository repository = mock(ReaperRecoveryRepository.class);
        SchedulerReadyTaskPublisher readyPublisher = mock(SchedulerReadyTaskPublisher.class);
        SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
        StaleDispatchRecoveryService service = new StaleDispatchRecoveryService(
                repository, readyPublisher, schedulerProperties(), new SchedulerMetrics(meterRegistry), clock);

        Instant cutoff = clock.instant().minusSeconds(60);
        StaleDispatchRecoverableTaskRecord candidate = new StaleDispatchRecoverableTaskRecord(2L, "sleep", "corr-2", cutoff.minusSeconds(1));
        StaleDispatchRecoverableTaskRecord refreshed = new StaleDispatchRecoverableTaskRecord(2L, "sleep", "corr-2", clock.instant());

        when(repository.findStaleDispatchCandidates(2, cutoff)).thenReturn(List.of(candidate));
        when(repository.refreshStaleDispatch(2L, cutoff)).thenReturn(Optional.of(refreshed));
        org.mockito.Mockito.doThrow(new IllegalStateException("republish failed")).when(readyPublisher).publish(any());

        assertThatThrownBy(service::recoverStaleDispatches)
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("republish failed");

        assertThat(meterRegistry.find(MetricNames.SCHEDULER_READY_PUBLISH_FAILED_TOTAL).counter().count()).isEqualTo(1.0);
        assertThat(meterRegistry.find(MetricNames.SCHEDULER_READY_PUBLISHED_TOTAL).counter()).isNull();
        assertThat(meterRegistry.find(MetricNames.SCHEDULER_STALE_DISPATCH_RECOVERED_TOTAL).counter()).isNull();
    }

    @Test
    void recoverStaleDispatchesSkipsCandidatesThatLoseAuthorityOnRefresh() {
        ReaperRecoveryRepository repository = mock(ReaperRecoveryRepository.class);
        SchedulerReadyTaskPublisher readyPublisher = mock(SchedulerReadyTaskPublisher.class);
        StaleDispatchRecoveryService service = new StaleDispatchRecoveryService(repository, readyPublisher, schedulerProperties(), schedulerMetrics(), clock);

        Instant cutoff = clock.instant().minusSeconds(60);
        StaleDispatchRecoverableTaskRecord candidate = new StaleDispatchRecoverableTaskRecord(3L, "sleep", "corr-3", cutoff.minusSeconds(1));

        when(repository.findStaleDispatchCandidates(2, cutoff)).thenReturn(List.of(candidate), List.of());
        when(repository.refreshStaleDispatch(3L, cutoff)).thenReturn(Optional.empty());

        service.recoverStaleDispatches();

        verify(readyPublisher, never()).publish(any());
    }

    @Test
    void recoverStaleDispatchesDoesNotRepublishWhenCancellationWinsRefreshRace() {
        ReaperRecoveryRepository repository = mock(ReaperRecoveryRepository.class);
        SchedulerReadyTaskPublisher readyPublisher = mock(SchedulerReadyTaskPublisher.class);
        StaleDispatchRecoveryService service = new StaleDispatchRecoveryService(repository, readyPublisher, schedulerProperties(), schedulerMetrics(), clock);

        Instant cutoff = clock.instant().minusSeconds(60);
        StaleDispatchRecoverableTaskRecord candidate = new StaleDispatchRecoverableTaskRecord(4L, "sleep", "corr-cancel-race", cutoff.minusSeconds(1));

        when(repository.findStaleDispatchCandidates(2, cutoff)).thenReturn(List.of(candidate), List.of());
        when(repository.refreshStaleDispatch(4L, cutoff)).thenReturn(Optional.empty());

        service.recoverStaleDispatches();

        verify(readyPublisher, never()).publish(any());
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
}
