package dev.ammarsalman.tasks.worker.kafka;

import dev.ammarsalman.tasks.common.EventType;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.message.TaskDlqMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import dev.ammarsalman.tasks.common.observability.ObservabilityEvents;
import dev.ammarsalman.tasks.worker.metrics.WorkerMetrics;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRecord;
import java.time.Clock;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class WorkerRuntimeSideEffectPublisher {

    private static final Logger LOGGER = LoggerFactory.getLogger(WorkerRuntimeSideEffectPublisher.class);
    private static final String WORKER_SOURCE = "worker";

    private final WorkerTaskEventPublisher workerTaskEventPublisher;
    private final WorkerTaskDlqPublisher workerTaskDlqPublisher;
    private final WorkerMetrics workerMetrics;
    private final Clock clock;

    public WorkerRuntimeSideEffectPublisher(
            WorkerTaskEventPublisher workerTaskEventPublisher,
            WorkerTaskDlqPublisher workerTaskDlqPublisher,
            WorkerMetrics workerMetrics,
            Clock clock) {
        this.workerTaskEventPublisher = workerTaskEventPublisher;
        this.workerTaskDlqPublisher = workerTaskDlqPublisher;
        this.workerMetrics = workerMetrics;
        this.clock = clock;
    }

    public void publishRunningBestEffort(WorkerTaskRecord task) {
        publishEventBestEffort(eventMessage(EventType.TASK_RUNNING, task, TaskStatus.RUNNING));
    }

    public void publishSucceededBestEffort(WorkerTaskRecord task) {
        publishEventBestEffort(eventMessage(EventType.TASK_SUCCEEDED, task, TaskStatus.SUCCEEDED));
    }

    public void publishFailureBestEffort(WorkerTaskRecord task) {
        publishEventBestEffort(eventMessage(EventType.TASK_FAILED, task, TaskStatus.RUNNING));
    }

    public void publishRetryingBestEffort(WorkerTaskRecord task) {
        publishEventBestEffort(eventMessage(EventType.TASK_RETRYING, task, TaskStatus.RETRYING));
    }

    public void publishDeadBestEffort(WorkerTaskRecord task) {
        publishEventBestEffort(eventMessage(EventType.TASK_DEAD, task, TaskStatus.DEAD));
    }

    public void publishRequiredDlq(WorkerTaskRecord task) {
        try {
            workerTaskDlqPublisher.publish(new TaskDlqMessage(
                    task.id(),
                    task.taskType(),
                    task.deadReason(),
                    task.lastError(),
                    task.attempts(),
                    task.maxRetries(),
                    task.correlationId(),
                    clock.instant()));
            workerMetrics.recordDlqPublishSuccess(task.deadReason());
            LOGGER.info("event={}, service=worker, mode={}, experiment_run_id={}, task_id={}, correlation_id={}, reason={}",
                    ObservabilityEvents.TASK_DLQ_PUBLISHED,
                    workerMetrics.mode(),
                    workerMetrics.experimentRunId(),
                    task.id(),
                    task.correlationId(),
                    task.deadReason());
        } catch (RuntimeException exception) {
            LOGGER.warn("event={}, service=worker, mode={}, experiment_run_id={}, task_id={}, correlation_id={}, reason={}",
                    ObservabilityEvents.TASK_DLQ_PUBLISH_FAILED,
                    workerMetrics.mode(),
                    workerMetrics.experimentRunId(),
                    task.id(),
                    task.correlationId(),
                    task.deadReason(),
                    exception);
            throw exception;
        }
    }

    private void publishEventBestEffort(TaskEventMessage message) {
        try {
            workerTaskEventPublisher.publish(message);
        } catch (RuntimeException exception) {
            LOGGER.warn("Worker task event publish failed: taskId={}, eventType={}", message.taskId(), message.eventType(), exception);
        }
    }

    private TaskEventMessage eventMessage(EventType eventType, WorkerTaskRecord task, TaskStatus status) {
        return new TaskEventMessage(
                UUID.randomUUID().toString(),
                eventType,
                task.id(),
                status,
                task.attempts(),
                task.correlationId(),
                WORKER_SOURCE,
                clock.instant()
        );
    }
}
