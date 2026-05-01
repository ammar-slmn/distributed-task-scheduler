package dev.ammarsalman.tasks.scheduler.reaper;

import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.EventType;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.message.TaskDlqMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import dev.ammarsalman.tasks.common.observability.ObservabilityEvents;
import dev.ammarsalman.tasks.common.retry.RetryBackoffCalculator;
import dev.ammarsalman.tasks.scheduler.config.SchedulerProperties;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerReadyTaskPublisher;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerTaskDlqPublisher;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerTaskEventPublisher;
import dev.ammarsalman.tasks.scheduler.metrics.SchedulerMetrics;
import dev.ammarsalman.tasks.scheduler.repository.ReaperRecoverableTaskRecord;
import dev.ammarsalman.tasks.scheduler.repository.ReaperRecoveryRepository;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class ExpiredLeaseRecoveryService {

    private static final Logger LOGGER = LoggerFactory.getLogger(ExpiredLeaseRecoveryService.class);
    private static final String REAPER_SOURCE = "scheduler-reaper";
    private static final String LEASE_EXPIRED_ERROR = "lease expired before completion";

    private final ReaperRecoveryRepository repository;
    private final SchedulerReadyTaskPublisher readyTaskPublisher;
    private final SchedulerTaskEventPublisher taskEventPublisher;
    private final SchedulerTaskDlqPublisher taskDlqPublisher;
    private final RetryBackoffCalculator retryBackoffCalculator;
    private final SchedulerProperties schedulerProperties;
    private final SchedulerMetrics schedulerMetrics;
    private final Clock clock;

    public ExpiredLeaseRecoveryService(
            ReaperRecoveryRepository repository,
            SchedulerReadyTaskPublisher readyTaskPublisher,
            SchedulerTaskEventPublisher taskEventPublisher,
            SchedulerTaskDlqPublisher taskDlqPublisher,
            RetryBackoffCalculator retryBackoffCalculator,
            SchedulerProperties schedulerProperties,
            SchedulerMetrics schedulerMetrics,
            Clock clock) {
        this.repository = repository;
        this.readyTaskPublisher = readyTaskPublisher;
        this.taskEventPublisher = taskEventPublisher;
        this.taskDlqPublisher = taskDlqPublisher;
        this.retryBackoffCalculator = retryBackoffCalculator;
        this.schedulerProperties = schedulerProperties;
        this.schedulerMetrics = schedulerMetrics;
        this.clock = clock;
    }

    public int recoverExpiredLeases() {
        int recoveredCount = 0;

        while (true) {
            int loopRecoveries = 0;
            loopRecoveries += replayPendingDeadSideEffects();
            loopRecoveries += recoverRetryableExpiredLeases();
            loopRecoveries += recoverExhaustedExpiredLeases();

            if (loopRecoveries == 0) {
                return recoveredCount;
            }

            recoveredCount += loopRecoveries;
        }
    }

    private int replayPendingDeadSideEffects() {
        List<ReaperRecoverableTaskRecord> pendingTasks = repository.findPendingExpiredLeaseDeadSideEffects(schedulerProperties.getClaimBatchSize());
        for (ReaperRecoverableTaskRecord pendingTask : pendingTasks) {
            publishRequiredDeadSideEffects(pendingTask);
        }
        return pendingTasks.size();
    }

    private int recoverRetryableExpiredLeases() {
        List<ReaperRecoverableTaskRecord> candidates = repository.findExpiredLeaseRetryCandidates(schedulerProperties.getClaimBatchSize());
        int recoveredCount = 0;

        for (ReaperRecoverableTaskRecord candidate : candidates) {
            long backoffMs = retryBackoffCalculator.calculateDelay(candidate.attempts()).toMillis();
            Optional<ReaperRecoverableTaskRecord> recoveredTask = repository.recoverExpiredLeaseToRetrying(candidate.id(), backoffMs, LEASE_EXPIRED_ERROR);
            if (recoveredTask.isEmpty()) {
                LOGGER.info("Expired-lease retry recovery lost authority for taskId={}", candidate.id());
                continue;
            }

            publishRetryingEventBestEffort(recoveredTask.get());
            schedulerMetrics.recordReaperRecovered("expired_lease");
            schedulerMetrics.recordRetryScheduled("expired_lease");
            recordExpiredLeaseLatency(candidate.leaseExpiresAt(), "expired_lease");
            LOGGER.info("event={}, service=scheduler, mode={}, experiment_run_id={}, task_id={}, correlation_id={}, reason=expired_lease, status_after={}",
                    ObservabilityEvents.TASK_REAPER_RECOVERED,
                    schedulerProperties.getMode(),
                    schedulerProperties.getObservability().getExperimentRunId(),
                    recoveredTask.get().id(),
                    recoveredTask.get().correlationId(),
                    recoveredTask.get().status());
            if (recoveredTask.get().dueNow()) {
                publishReadyFromReaper(recoveredTask.get());
            }
            recoveredCount += 1;
        }

        return recoveredCount;
    }

    private int recoverExhaustedExpiredLeases() {
        List<ReaperRecoverableTaskRecord> candidates = repository.findExpiredLeaseDeadCandidates(schedulerProperties.getClaimBatchSize());
        int recoveredCount = 0;

        for (ReaperRecoverableTaskRecord candidate : candidates) {
            Optional<ReaperRecoverableTaskRecord> deadTask = repository.recoverExpiredLeaseToDead(candidate.id(), LEASE_EXPIRED_ERROR);
            if (deadTask.isEmpty()) {
                LOGGER.info("Expired-lease dead recovery lost authority for taskId={}", candidate.id());
                continue;
            }

            schedulerMetrics.recordReaperDead(DeadReason.LEASE_EXPIRED_MAX_RETRIES.name());
            schedulerMetrics.recordReaperRecovered("expired_lease");
            schedulerMetrics.recordTaskCompleted(deadTask.get(), "dead");
            publishRequiredDeadSideEffects(deadTask.get());
            recordExpiredLeaseLatency(candidate.leaseExpiresAt(), DeadReason.LEASE_EXPIRED_MAX_RETRIES.name());
            LOGGER.info("event={}, service=scheduler, mode={}, experiment_run_id={}, task_id={}, correlation_id={}, reason={}, status_after=DEAD",
                    ObservabilityEvents.TASK_REAPER_DEAD,
                    schedulerProperties.getMode(),
                    schedulerProperties.getObservability().getExperimentRunId(),
                    deadTask.get().id(),
                    deadTask.get().correlationId(),
                    DeadReason.LEASE_EXPIRED_MAX_RETRIES.name());
            recoveredCount += 1;
        }
        return recoveredCount;
    }

    private void publishReadyFromReaper(ReaperRecoverableTaskRecord task) {
        try {
            readyTaskPublisher.publish(new ReadyTaskMessage(
                    task.id(),
                    task.taskType(),
                    task.correlationId(),
                    clock.instant()));
            schedulerMetrics.recordReadyPublishSuccess();
        } catch (RuntimeException exception) {
            schedulerMetrics.recordReadyPublishFailure();
            LOGGER.warn("event={}, service=scheduler, mode={}, experiment_run_id={}, task_id={}, correlation_id={}, reason=reaper_ready_publish_failed",
                    ObservabilityEvents.TASK_READY_PUBLISH_FAILED,
                    schedulerProperties.getMode(),
                    schedulerProperties.getObservability().getExperimentRunId(),
                    task.id(),
                    task.correlationId(),
                    exception);
            throw exception;
        }
    }

    private void publishRetryingEventBestEffort(ReaperRecoverableTaskRecord task) {
        try {
            taskEventPublisher.publish(eventMessage(EventType.TASK_RETRYING, task, TaskStatus.RETRYING));
        } catch (RuntimeException exception) {
            LOGGER.warn("Reaper retry event publish failed for taskId={}", task.id(), exception);
        }
    }

    private void publishRequiredDeadSideEffects(ReaperRecoverableTaskRecord task) {
        taskEventPublisher.publish(eventMessage(EventType.TASK_DEAD, task, TaskStatus.DEAD));
        try {
            taskDlqPublisher.publish(new TaskDlqMessage(
                    task.id(),
                    task.taskType(),
                    task.deadReason(),
                    task.lastError(),
                    task.attempts(),
                    task.maxRetries(),
                    task.correlationId(),
                    clock.instant()));
            schedulerMetrics.recordReaperDlqSuccess(task.deadReason().name());
            LOGGER.info("event={}, service=scheduler, mode={}, experiment_run_id={}, task_id={}, correlation_id={}, reason={}",
                    ObservabilityEvents.TASK_DLQ_PUBLISHED,
                    schedulerProperties.getMode(),
                    schedulerProperties.getObservability().getExperimentRunId(),
                    task.id(),
                    task.correlationId(),
                    task.deadReason());
        } catch (RuntimeException exception) {
            LOGGER.warn("event={}, service=scheduler, mode={}, experiment_run_id={}, task_id={}, correlation_id={}, reason={}",
                    ObservabilityEvents.TASK_DLQ_PUBLISH_FAILED,
                    schedulerProperties.getMode(),
                    schedulerProperties.getObservability().getExperimentRunId(),
                    task.id(),
                    task.correlationId(),
                    task.deadReason(),
                    exception);
            throw exception;
        }

        if (!repository.clearPendingDeadSideEffects(task.id(), task.deadReason())) {
            LOGGER.warn("Reaper dead side effects published but pending marker was not cleared for taskId={}", task.id());
        }
    }

    private void recordExpiredLeaseLatency(Instant leaseExpiresAt, String reason) {
        if (leaseExpiresAt != null) {
            schedulerMetrics.recordRecoveryLatency(Duration.between(leaseExpiresAt, clock.instant()), reason);
        }
    }

    private TaskEventMessage eventMessage(EventType eventType, ReaperRecoverableTaskRecord task, TaskStatus status) {
        return new TaskEventMessage(
                UUID.randomUUID().toString(),
                eventType,
                task.id(),
                status,
                task.attempts(),
                task.correlationId(),
                REAPER_SOURCE,
                clock.instant());
    }
}
