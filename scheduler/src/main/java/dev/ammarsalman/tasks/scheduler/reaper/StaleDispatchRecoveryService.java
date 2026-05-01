package dev.ammarsalman.tasks.scheduler.reaper;

import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.observability.ObservabilityEvents;
import dev.ammarsalman.tasks.scheduler.config.SchedulerProperties;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerReadyTaskPublisher;
import dev.ammarsalman.tasks.scheduler.metrics.SchedulerMetrics;
import dev.ammarsalman.tasks.scheduler.repository.ReaperRecoveryRepository;
import dev.ammarsalman.tasks.scheduler.repository.StaleDispatchRecoverableTaskRecord;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class StaleDispatchRecoveryService {

    private static final Logger LOGGER = LoggerFactory.getLogger(StaleDispatchRecoveryService.class);

    private final ReaperRecoveryRepository repository;
    private final SchedulerReadyTaskPublisher readyTaskPublisher;
    private final SchedulerProperties schedulerProperties;
    private final SchedulerMetrics schedulerMetrics;
    private final Clock clock;

    public StaleDispatchRecoveryService(
            ReaperRecoveryRepository repository,
            SchedulerReadyTaskPublisher readyTaskPublisher,
            SchedulerProperties schedulerProperties,
            SchedulerMetrics schedulerMetrics,
            Clock clock) {
        this.repository = repository;
        this.readyTaskPublisher = readyTaskPublisher;
        this.schedulerProperties = schedulerProperties;
        this.schedulerMetrics = schedulerMetrics;
        this.clock = clock;
    }

    public int recoverStaleDispatches() {
        int recoveredCount = 0;

        while (true) {
            Instant cutoff = clock.instant().minusSeconds(schedulerProperties.getDispatchTimeoutSeconds());
            List<StaleDispatchRecoverableTaskRecord> candidates = repository.findStaleDispatchCandidates(schedulerProperties.getClaimBatchSize(), cutoff);
            if (candidates.isEmpty()) {
                return recoveredCount;
            }

            for (StaleDispatchRecoverableTaskRecord candidate : candidates) {
                Optional<StaleDispatchRecoverableTaskRecord> refreshedTask = repository.refreshStaleDispatch(candidate.id(), cutoff);
                if (refreshedTask.isEmpty()) {
                    LOGGER.info("Stale-dispatch recovery lost authority for taskId={}", candidate.id());
                    continue;
                }

                try {
                    readyTaskPublisher.publish(new ReadyTaskMessage(
                            refreshedTask.get().id(),
                            refreshedTask.get().taskType(),
                            refreshedTask.get().correlationId(),
                            clock.instant()));
                    schedulerMetrics.recordReadyPublishSuccess();
                } catch (RuntimeException exception) {
                    schedulerMetrics.recordReadyPublishFailure();
                    LOGGER.warn("event={}, service=scheduler, mode={}, experiment_run_id={}, task_id={}, correlation_id={}, reason=stale_dispatch_ready_publish_failed",
                            ObservabilityEvents.TASK_READY_PUBLISH_FAILED,
                            schedulerProperties.getMode(),
                            schedulerProperties.getObservability().getExperimentRunId(),
                            refreshedTask.get().id(),
                            refreshedTask.get().correlationId(),
                            exception);
                    throw exception;
                }
                schedulerMetrics.recordStaleDispatchRecovered();
                schedulerMetrics.recordReaperRecovered("stale_dispatch");
                schedulerMetrics.recordRecoveryLatency(Duration.between(candidate.dispatchedAt(), clock.instant()), "stale_dispatch");
                LOGGER.info("event={}, service=scheduler, mode={}, experiment_run_id={}, task_id={}, correlation_id={}, reason=stale_dispatch",
                        ObservabilityEvents.TASK_REAPER_RECOVERED,
                        schedulerProperties.getMode(),
                        schedulerProperties.getObservability().getExperimentRunId(),
                        refreshedTask.get().id(),
                        refreshedTask.get().correlationId());
                recoveredCount += 1;
            }
        }
    }
}
