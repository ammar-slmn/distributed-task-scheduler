package dev.ammarsalman.tasks.api.service;

import dev.ammarsalman.tasks.api.config.ApiProperties;
import dev.ammarsalman.tasks.api.kafka.ApiReadyTaskPublisher;
import dev.ammarsalman.tasks.api.metrics.ApiMetrics;
import dev.ammarsalman.tasks.api.repository.StoredTaskRecord;
import dev.ammarsalman.tasks.api.repository.TaskRecordRepository;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.observability.ObservabilityEvents;
import java.time.Clock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class ImmediateTaskDispatcher {

    private static final Logger LOGGER = LoggerFactory.getLogger(ImmediateTaskDispatcher.class);

    private final TaskRecordRepository taskRecordRepository;
    private final ApiReadyTaskPublisher readyTaskPublisher;
    private final Clock clock;
    private final ApiProperties apiProperties;
    private final ApiMetrics apiMetrics;

    ImmediateTaskDispatcher(
            TaskRecordRepository taskRecordRepository,
            ApiReadyTaskPublisher readyTaskPublisher,
            Clock clock,
            ApiProperties apiProperties,
            ApiMetrics apiMetrics) {

        this.taskRecordRepository = taskRecordRepository;
        this.readyTaskPublisher = readyTaskPublisher;
        this.clock = clock;
        this.apiProperties = apiProperties;
        this.apiMetrics = apiMetrics;
    }

    StoredTaskRecord dispatchIfDueNow(StoredTaskRecord storedTask) {
        if (!taskRecordRepository.isDueNow(storedTask.id())) {
            return storedTask;
        }

        try {
            readyTaskPublisher.publish(new ReadyTaskMessage(
                    storedTask.id(),
                    storedTask.taskType(),
                    storedTask.correlationId(),
                    clock.instant()));
            apiMetrics.recordReadyPublishSuccess();
        } catch (RuntimeException exception) {
            apiMetrics.recordReadyPublishFailure();
            LOGGER.warn("event={}, service=api, mode={}, experiment_run_id={}, task_id={}, correlation_id={}, reason=ready_publish_failed",
                    ObservabilityEvents.TASK_READY_PUBLISH_FAILED,
                    apiProperties.getMode(),
                    apiProperties.getObservability().getExperimentRunId(),
                    storedTask.id(),
                    storedTask.correlationId(),
                    exception);
            return storedTask;
        }

        LOGGER.info("event={}, service=api, mode={}, experiment_run_id={}, task_id={}, correlation_id={}",
                ObservabilityEvents.TASK_READY_PUBLISHED,
                apiProperties.getMode(),
                apiProperties.getObservability().getExperimentRunId(),
                storedTask.id(),
                storedTask.correlationId());

        return taskRecordRepository.markDispatched(storedTask.id())
                .orElseGet(() -> resolvePostReadyPublishState(storedTask.id()));
    }

    private StoredTaskRecord resolvePostReadyPublishState(long taskId) {
        StoredTaskRecord currentTask = taskRecordRepository.findById(taskId)
                .orElseThrow(() -> new IllegalStateException("Ready publish succeeded but task %d could not be reloaded".formatted(taskId)));

        if (currentTask.status() == TaskStatus.DEAD && currentTask.deadReason() == DeadReason.CANCELLED) {
            return currentTask;
        }

        if (isSafelyDispatched(currentTask) || currentTask.status() == TaskStatus.RUNNING || currentTask.status() == TaskStatus.SUCCEEDED || isWorkerOwnedDeadState(currentTask)) {
            return currentTask;
        }

        throw new IllegalStateException("Ready publish succeeded but dispatched_at update failed for task %d".formatted(taskId));
    }

    private boolean isWorkerOwnedDeadState(StoredTaskRecord currentTask) {
        return currentTask.status() == TaskStatus.DEAD && currentTask.deadReason() != null && currentTask.deadReason() != DeadReason.CANCELLED;
    }

    private boolean isSafelyDispatched(StoredTaskRecord currentTask) {
        return (currentTask.status() == TaskStatus.QUEUED || currentTask.status() == TaskStatus.RETRYING) && currentTask.dispatchedAt() != null;
    }

}
