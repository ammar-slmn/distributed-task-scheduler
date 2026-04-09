package dev.ammarsalman.tasks.scheduler.reaper;

import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.EventType;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.message.TaskDlqMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import dev.ammarsalman.tasks.common.retry.RetryBackoffCalculator;
import dev.ammarsalman.tasks.scheduler.config.SchedulerProperties;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerReadyTaskPublisher;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerTaskDlqPublisher;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerTaskEventPublisher;
import dev.ammarsalman.tasks.scheduler.repository.ReaperRecoverableTaskRecord;
import dev.ammarsalman.tasks.scheduler.repository.ReaperRecoveryRepository;
import java.time.Clock;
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
    private final Clock clock;

    public ExpiredLeaseRecoveryService(
            ReaperRecoveryRepository repository,
            SchedulerReadyTaskPublisher readyTaskPublisher,
            SchedulerTaskEventPublisher taskEventPublisher,
            SchedulerTaskDlqPublisher taskDlqPublisher,
            RetryBackoffCalculator retryBackoffCalculator,
            SchedulerProperties schedulerProperties,
            Clock clock) {
        this.repository = repository;
        this.readyTaskPublisher = readyTaskPublisher;
        this.taskEventPublisher = taskEventPublisher;
        this.taskDlqPublisher = taskDlqPublisher;
        this.retryBackoffCalculator = retryBackoffCalculator;
        this.schedulerProperties = schedulerProperties;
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
            if (recoveredTask.get().dueNow()) {
                readyTaskPublisher.publish(new ReadyTaskMessage(
                        recoveredTask.get().id(),
                        recoveredTask.get().taskType(),
                        recoveredTask.get().correlationId(),
                        clock.instant()));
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

            publishRequiredDeadSideEffects(deadTask.get());
            recoveredCount += 1;
        }
        return recoveredCount;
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
        taskDlqPublisher.publish(new TaskDlqMessage(
                task.id(),
                task.taskType(),
                task.deadReason(),
                task.lastError(),
                task.attempts(),
                task.maxRetries(),
                task.correlationId(),
                clock.instant()));

        if (!repository.clearPendingDeadSideEffects(task.id(), task.deadReason())) {
            LOGGER.warn("Reaper dead side effects published but pending marker was not cleared for taskId={}", task.id());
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
