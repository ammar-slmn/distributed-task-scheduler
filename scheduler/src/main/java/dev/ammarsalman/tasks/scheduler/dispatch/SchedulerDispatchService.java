package dev.ammarsalman.tasks.scheduler.dispatch;

import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.observability.ObservabilityEvents;
import dev.ammarsalman.tasks.scheduler.config.SchedulerProperties;
import dev.ammarsalman.tasks.scheduler.kafka.SchedulerReadyTaskPublisher;
import dev.ammarsalman.tasks.scheduler.metrics.SchedulerMetrics;
import dev.ammarsalman.tasks.scheduler.repository.DispatchableTaskRecord;
import dev.ammarsalman.tasks.scheduler.repository.TaskDispatchRepository;
import java.time.Clock;
import java.util.List;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

@Service
public class SchedulerDispatchService {

    private static final Logger LOGGER = LoggerFactory.getLogger(SchedulerDispatchService.class);

    private final TaskDispatchRepository repository;
    private final SchedulerReadyTaskPublisher readyTaskPublisher;
    private final SchedulerProperties schedulerProperties;
    private final SchedulerMetrics schedulerMetrics;
    private final Clock clock;

    public SchedulerDispatchService(
            TaskDispatchRepository repository,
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

    public int dispatchDueTasks() {
        int publishedCount = 0;

        while (true) {
            List<DispatchableTaskRecord> claimedTasks = repository.claimDueTasks(schedulerProperties.getClaimBatchSize());
            schedulerMetrics.recordClaimed(claimedTasks.size());
            if (claimedTasks.isEmpty()) {
                return publishedCount;
            }
            LOGGER.info("event={}, service=scheduler, mode={}, experiment_run_id={}, claimed_count={}",
                    ObservabilityEvents.TASK_CLAIMED,
                    schedulerProperties.getMode(),
                    schedulerProperties.getObservability().getExperimentRunId(),
                    claimedTasks.size());

            for (DispatchableTaskRecord claimedTask : claimedTasks) {
                DispatchableTaskRecord taskToPublish = reloadClaimedTaskForPublish(claimedTask);
                if (taskToPublish == null) {
                    continue;
                }

                try {
                    readyTaskPublisher.publish(new ReadyTaskMessage(
                            taskToPublish.id(),
                            taskToPublish.taskType(),
                            taskToPublish.correlationId(),
                            clock.instant()));
                    schedulerMetrics.recordReadyPublishSuccess();
                    LOGGER.info("event={}, service=scheduler, mode={}, experiment_run_id={}, task_id={}, correlation_id={}",
                            ObservabilityEvents.TASK_READY_PUBLISHED,
                            schedulerProperties.getMode(),
                            schedulerProperties.getObservability().getExperimentRunId(),
                            taskToPublish.id(),
                            taskToPublish.correlationId());
                } catch (RuntimeException exception) {
                    schedulerMetrics.recordReadyPublishFailure();
                    LOGGER.warn("event={}, service=scheduler, mode={}, experiment_run_id={}, task_id={}, correlation_id={}, reason=ready_publish_failed",
                            ObservabilityEvents.TASK_READY_PUBLISH_FAILED,
                            schedulerProperties.getMode(),
                            schedulerProperties.getObservability().getExperimentRunId(),
                            taskToPublish.id(),
                            taskToPublish.correlationId(),
                            exception);
                    throw exception;
                }
                publishedCount += 1;
            }
        }
    }

    private DispatchableTaskRecord reloadClaimedTaskForPublish(DispatchableTaskRecord claimedTask) {
        DispatchableTaskRecord currentTask = repository.findById(claimedTask.id())
                .orElseThrow(() -> new IllegalStateException("Claimed task %d could not be reloaded".formatted(claimedTask.id())));

        if (currentTask.status() == TaskStatus.DEAD
                && currentTask.deadReason() == DeadReason.CANCELLED
                && currentTask.dispatchedAt() == null) {
            return null;
        }

        if (currentTask.status() != claimedTask.status() || !Objects.equals(currentTask.dispatchedAt(), claimedTask.dispatchedAt())) {
            throw new IllegalStateException(
                    "Claim marker mismatch before publish for task %d".formatted(claimedTask.id()));
        }

        return currentTask;
    }
}
