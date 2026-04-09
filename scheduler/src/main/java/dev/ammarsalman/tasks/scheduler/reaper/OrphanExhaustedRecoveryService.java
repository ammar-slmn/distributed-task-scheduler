package dev.ammarsalman.tasks.scheduler.reaper;

import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.EventType;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.message.TaskDlqMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import dev.ammarsalman.tasks.scheduler.config.SchedulerProperties;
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
public class OrphanExhaustedRecoveryService {

    private static final Logger LOGGER = LoggerFactory.getLogger(OrphanExhaustedRecoveryService.class);
    private static final String REAPER_SOURCE = "scheduler-reaper";
    private static final String ORPHAN_EXHAUSTED_ERROR = "retry budget exhausted without active lease";

    private final ReaperRecoveryRepository repository;
    private final SchedulerTaskEventPublisher taskEventPublisher;
    private final SchedulerTaskDlqPublisher taskDlqPublisher;
    private final SchedulerProperties schedulerProperties;
    private final Clock clock;

    public OrphanExhaustedRecoveryService(
            ReaperRecoveryRepository repository,
            SchedulerTaskEventPublisher taskEventPublisher,
            SchedulerTaskDlqPublisher taskDlqPublisher,
            SchedulerProperties schedulerProperties,
            Clock clock
    ) {
        this.repository = repository;
        this.taskEventPublisher = taskEventPublisher;
        this.taskDlqPublisher = taskDlqPublisher;
        this.schedulerProperties = schedulerProperties;
        this.clock = clock;
    }

    public int recoverOrphanExhausted() {
        int recoveredCount = 0;

        while (true) {
            int loopRecoveries = 0;
            loopRecoveries += replayPendingDeadSideEffects();
            loopRecoveries += recoverNewOrphanExhaustedDeadTransitions();

            if (loopRecoveries == 0) {
                return recoveredCount;
            }

            recoveredCount += loopRecoveries;
        }
    }

    private int replayPendingDeadSideEffects() {
        List<ReaperRecoverableTaskRecord> pendingTasks = repository.findPendingOrphanExhaustedDeadSideEffects(schedulerProperties.getClaimBatchSize());
        for (ReaperRecoverableTaskRecord pendingTask : pendingTasks) {
            publishRequiredDeadSideEffects(pendingTask);
        }
        return pendingTasks.size();
    }

    private int recoverNewOrphanExhaustedDeadTransitions() {
        List<ReaperRecoverableTaskRecord> candidates = repository.findOrphanExhaustedCandidates(schedulerProperties.getClaimBatchSize());
        int recoveredCount = 0;

        for (ReaperRecoverableTaskRecord candidate : candidates) {
            Optional<ReaperRecoverableTaskRecord> deadTask = repository.recoverOrphanExhaustedToDead(candidate.id(), ORPHAN_EXHAUSTED_ERROR);
            if (deadTask.isEmpty()) {
                LOGGER.info("Orphan exhausted dead recovery lost authority for taskId={}", candidate.id());
                continue;
            }

            publishRequiredDeadSideEffects(deadTask.get());
            recoveredCount += 1;
        }

        return recoveredCount;
    }

    private void publishRequiredDeadSideEffects(ReaperRecoverableTaskRecord task) {
        taskEventPublisher.publish(eventMessage(EventType.TASK_DEAD, task));
        taskDlqPublisher.publish(new TaskDlqMessage(
                task.id(),
                task.taskType(),
                task.deadReason(),
                task.lastError(),
                task.attempts(),
                task.maxRetries(),
                task.correlationId(),
                clock.instant()));

        if (!repository.clearPendingDeadSideEffects(task.id(), DeadReason.MAX_RETRIES_EXHAUSTED_NO_ACTIVE_LEASE)) {
            LOGGER.warn("Orphan exhausted dead side effects published but pending marker was not cleared for taskId={}", task.id());
        }
    }

    private TaskEventMessage eventMessage(EventType eventType, ReaperRecoverableTaskRecord task) {
        return new TaskEventMessage(
                UUID.randomUUID().toString(),
                eventType,
                task.id(),
                TaskStatus.DEAD,
                task.attempts(),
                task.correlationId(),
                REAPER_SOURCE,
                clock.instant());
    }
}
