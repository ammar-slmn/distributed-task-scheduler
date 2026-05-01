package dev.ammarsalman.tasks.api.service;

import dev.ammarsalman.tasks.api.config.ApiProperties;
import dev.ammarsalman.tasks.api.dto.SubmitTaskRequest;
import dev.ammarsalman.tasks.api.dto.TaskSubmissionOutcome;
import dev.ammarsalman.tasks.api.dto.TaskSubmissionResult;
import dev.ammarsalman.tasks.api.dto.TaskView;
import dev.ammarsalman.tasks.api.kafka.ApiReadyTaskPublisher;
import dev.ammarsalman.tasks.api.kafka.ApiTaskEventPublisher;
import dev.ammarsalman.tasks.api.metrics.ApiMetrics;
import dev.ammarsalman.tasks.api.repository.NewTaskRecord;
import dev.ammarsalman.tasks.api.repository.StoredTaskRecord;
import dev.ammarsalman.tasks.api.repository.TaskCancelDecision;
import dev.ammarsalman.tasks.api.repository.TaskCancelOutcome;
import dev.ammarsalman.tasks.api.repository.TaskRecordRepository;
import dev.ammarsalman.tasks.common.EventType;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import dev.ammarsalman.tasks.common.observability.ObservabilityEvents;
import java.time.Clock;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;

@Service
public class ApiTaskCommandService implements TaskCommandService {

    private static final Logger LOGGER = LoggerFactory.getLogger(ApiTaskCommandService.class);
    private static final String EVENT_SOURCE = "api";

    private final TaskRecordRepository taskRecordRepository;
    private final ApiTaskEventPublisher taskEventPublisher;
    private final TaskViewMapper taskViewMapper;
    private final IdempotencyReplayMatcher idempotencyReplayMatcher;
    private final ImmediateTaskDispatcher immediateTaskDispatcher;
    private final ApiProperties apiProperties;
    private final Clock clock;
    private final ApiMetrics apiMetrics;

    public ApiTaskCommandService(
            TaskRecordRepository taskRecordRepository,
            ApiTaskEventPublisher taskEventPublisher,
            ApiReadyTaskPublisher readyTaskPublisher,
            TaskViewMapper taskViewMapper,
            ApiProperties apiProperties,
            Clock clock,
            ApiMetrics apiMetrics) {


        this.taskRecordRepository = taskRecordRepository;
        this.taskEventPublisher = taskEventPublisher;
        this.taskViewMapper = taskViewMapper;
        this.idempotencyReplayMatcher = new IdempotencyReplayMatcher();
        this.immediateTaskDispatcher = new ImmediateTaskDispatcher(taskRecordRepository, readyTaskPublisher, clock, apiProperties, apiMetrics);
        this.apiProperties = apiProperties;
        this.clock = clock;
        this.apiMetrics = apiMetrics;
    }

    @Override
    public TaskSubmissionResult submit(SubmitTaskRequest request, String correlationId) {
        String effectiveCorrelationId = (correlationId == null || correlationId.isBlank())
                ? UUID.randomUUID().toString()
                : correlationId;
        LOGGER.info("event={}, service=api, mode={}, experiment_run_id={}, correlation_id={}, idempotency_key={}, task_type={}",
                ObservabilityEvents.TASK_SUBMIT_RECEIVED,
                apiProperties.getMode(),
                apiProperties.getObservability().getExperimentRunId(),
                effectiveCorrelationId,
                request.idempotencyKey(),
                request.taskType());

        try {
            StoredTaskRecord storedTask = taskRecordRepository.insert(new NewTaskRecord(
                    request.taskType(),
                    request.payload(),
                    request.scheduledTime(),
                    request.idempotencyKey(),
                    effectiveCorrelationId,
                    defaultMaxRetries()));
            apiMetrics.recordTaskSubmitted(storedTask);
            LOGGER.info("event={}, service=api, mode={}, experiment_run_id={}, task_id={}, correlation_id={}, status_after={}",
                    ObservabilityEvents.TASK_SUBMIT_PERSISTED,
                    apiProperties.getMode(),
                    apiProperties.getObservability().getExperimentRunId(),
                    storedTask.id(),
                    storedTask.correlationId(),
                    storedTask.status());

            try {
                taskEventPublisher.publish(submittedEvent(storedTask));
            } catch (RuntimeException exception) {
                LOGGER.warn("event={}, service=api, mode={}, experiment_run_id={}, task_id={}, correlation_id={}, reason=task_submitted_event_publish_failed",
                        ObservabilityEvents.TASK_SUBMIT_PUBLISH_FAILED,
                        apiProperties.getMode(),
                        apiProperties.getObservability().getExperimentRunId(),
                        storedTask.id(),
                        storedTask.correlationId(),
                        exception);
                return createdResult(storedTask);
            }

            return createdResult(immediateTaskDispatcher.dispatchIfDueNow(storedTask));
        } catch (DuplicateKeyException exception) {
            try {
                return handleDuplicateIdempotency(request, exception);
            } catch (TaskIdempotencyConflictException conflictException) {
                throw conflictException;
            }
        }
    }

    @Override
    public TaskView cancel(long taskId) {
        try {
            TaskCancelDecision cancelDecision = taskRecordRepository.cancel(taskId)
                    .orElseThrow(() -> new TaskNotFoundException("Task %d was not found".formatted(taskId)));

            if (cancelDecision.outcome() == TaskCancelOutcome.ACTIVE_RUNNING) {
                throw new TaskConflictException("Task is actively running");
            }

            if (cancelDecision.outcome() == TaskCancelOutcome.CANCELLED_NOW) {
                publishCancelledEvent(cancelDecision.task());
                apiMetrics.recordTaskCompleted(cancelDecision.task(), "cancelled");
                LOGGER.info("event={}, service=api, mode={}, experiment_run_id={}, task_id={}, correlation_id={}, status_after={}",
                        ObservabilityEvents.TASK_CANCELLED,
                        apiProperties.getMode(),
                        apiProperties.getObservability().getExperimentRunId(),
                        cancelDecision.task().id(),
                        cancelDecision.task().correlationId(),
                        cancelDecision.task().status());
            }

            return taskViewMapper.toTaskView(cancelDecision.task());
        } catch (TaskNotFoundException exception) {
            throw exception;
        }
    }

    private void publishCancelledEvent(StoredTaskRecord cancelledTask) {
        try {
            taskEventPublisher.publish(cancelledEvent(cancelledTask));
        } catch (RuntimeException exception) {
            LOGGER.warn("event={}, service=api, mode={}, experiment_run_id={}, task_id={}, correlation_id={}, reason=task_cancelled_event_publish_failed",
                    ObservabilityEvents.TASK_CANCEL_PUBLISH_FAILED,
                    apiProperties.getMode(),
                    apiProperties.getObservability().getExperimentRunId(),
                    cancelledTask.id(),
                    cancelledTask.correlationId(),
                    exception);
        }
    }

    private TaskSubmissionResult handleDuplicateIdempotency(SubmitTaskRequest request, DuplicateKeyException exception) {
        String idempotencyKey = request.idempotencyKey();
        if (idempotencyKey == null) {
            throw exception;
        }

        StoredTaskRecord existingTask = taskRecordRepository.findByIdempotencyKey(idempotencyKey)
                .orElseThrow(() -> new IllegalStateException("Duplicate idempotency key was raised but no existing task was found for key %s".formatted(idempotencyKey), exception));

        if (!idempotencyReplayMatcher.matches(request, existingTask)) {
            LOGGER.info("event={}, service=api, mode={}, experiment_run_id={}, task_id={}, correlation_id={}, idempotency_key={}",
                    ObservabilityEvents.TASK_SUBMIT_IDEMPOTENCY_CONFLICT,
                    apiProperties.getMode(),
                    apiProperties.getObservability().getExperimentRunId(),
                    existingTask.id(),
                    existingTask.correlationId(),
                    idempotencyKey);
            throw new TaskIdempotencyConflictException("Idempotency key already exists for a different task submission");
        }

        LOGGER.info("event={}, service=api, mode={}, experiment_run_id={}, task_id={}, correlation_id={}, idempotency_key={}",
                ObservabilityEvents.TASK_SUBMIT_IDEMPOTENT_REPLAY,
                apiProperties.getMode(),
                apiProperties.getObservability().getExperimentRunId(),
                existingTask.id(),
                existingTask.correlationId(),
                idempotencyKey);
        return new TaskSubmissionResult(TaskSubmissionOutcome.IDEMPOTENT_REPLAY, taskViewMapper.toTaskView(existingTask));
    }

    private int defaultMaxRetries() {
        return apiProperties.getMaxRetriesDefault();
    }

    private TaskEventMessage submittedEvent(StoredTaskRecord storedTask) {
        return new TaskEventMessage(
                UUID.randomUUID().toString(),
                EventType.TASK_SUBMITTED,
                storedTask.id(),
                storedTask.status(),
                storedTask.attempts(),
                storedTask.correlationId(),
                EVENT_SOURCE,
                clock.instant());
    }

    private TaskEventMessage cancelledEvent(StoredTaskRecord storedTask) {
        return new TaskEventMessage(
                UUID.randomUUID().toString(),
                EventType.TASK_CANCELLED,
                storedTask.id(),
                storedTask.status(),
                storedTask.attempts(),
                storedTask.correlationId(),
                EVENT_SOURCE,
                clock.instant());
    }

    private TaskSubmissionResult createdResult(StoredTaskRecord storedTask) {
        return new TaskSubmissionResult(TaskSubmissionOutcome.CREATED, taskViewMapper.toTaskView(storedTask));
    }
}
