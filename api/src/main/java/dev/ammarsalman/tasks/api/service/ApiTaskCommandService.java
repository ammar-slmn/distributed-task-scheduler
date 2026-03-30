package dev.ammarsalman.tasks.api.service;

import com.fasterxml.jackson.databind.JsonNode;
import dev.ammarsalman.tasks.api.config.ApiProperties;
import dev.ammarsalman.tasks.api.dto.SubmitTaskRequest;
import dev.ammarsalman.tasks.api.dto.TaskSubmissionOutcome;
import dev.ammarsalman.tasks.api.dto.TaskSubmissionResult;
import dev.ammarsalman.tasks.api.dto.TaskView;
import dev.ammarsalman.tasks.api.kafka.ApiReadyTaskPublisher;
import dev.ammarsalman.tasks.api.kafka.ApiTaskEventPublisher;
import dev.ammarsalman.tasks.api.repository.NewTaskRecord;
import dev.ammarsalman.tasks.api.repository.StoredTaskRecord;
import dev.ammarsalman.tasks.api.repository.TaskCancelDecision;
import dev.ammarsalman.tasks.api.repository.TaskCancelOutcome;
import dev.ammarsalman.tasks.api.repository.TaskRecordRepository;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.EventType;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.time.Instant;
import java.util.Objects;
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
    private final ApiReadyTaskPublisher readyTaskPublisher;
    private final TaskViewMapper taskViewMapper;
    private final ApiProperties apiProperties;
    private final Clock clock;
    private final Counter taskSubmittedPublishFailureCounter;
    private final Counter readyTaskPublishFailureCounter;
    private final Counter taskCancelledPublishFailureCounter;

    public ApiTaskCommandService(
            TaskRecordRepository taskRecordRepository,
            ApiTaskEventPublisher taskEventPublisher,
            ApiReadyTaskPublisher readyTaskPublisher,
            TaskViewMapper taskViewMapper,
            ApiProperties apiProperties,
            Clock clock,
            MeterRegistry meterRegistry) {


        this.taskRecordRepository = taskRecordRepository;
        this.taskEventPublisher = taskEventPublisher;
        this.readyTaskPublisher = readyTaskPublisher;
        this.taskViewMapper = taskViewMapper;
        this.apiProperties = apiProperties;
        this.clock = clock;
        this.taskSubmittedPublishFailureCounter = meterRegistry.counter("tasks.api.publish.failure", "type", "task_submitted");
        this.readyTaskPublishFailureCounter = meterRegistry.counter("tasks.api.publish.failure", "type", "ready_task");
        this.taskCancelledPublishFailureCounter = meterRegistry.counter("tasks.api.publish.failure", "type", "task_cancelled");
    }

    @Override
    public TaskSubmissionResult submit(SubmitTaskRequest request, String correlationId) {
        String effectiveCorrelationId = (correlationId == null || correlationId.isBlank())
                ? UUID.randomUUID().toString()
                : correlationId;

        StoredTaskRecord storedTask;
        try {
            storedTask = taskRecordRepository.insert(new NewTaskRecord(
                    request.taskType(),
                    request.payload(),
                    request.scheduledTime(),
                    request.idempotencyKey(),
                    effectiveCorrelationId,
                    defaultMaxRetries()));
        } catch (DuplicateKeyException exception) {
            return handleDuplicateIdempotency(request, exception);
        }

        try {
            taskEventPublisher.publish(submittedEvent(storedTask));
        } catch (RuntimeException exception) {
            taskSubmittedPublishFailureCounter.increment();
            LOGGER.warn("Task submitted event publish failed for task {}", storedTask.id(), exception);
            return createdResult(storedTask);
        }

        if (!taskRecordRepository.isDueNow(storedTask.id())) {
            return createdResult(storedTask);
        }

        try {
            readyTaskPublisher.publish(new ReadyTaskMessage(
                    storedTask.id(),
                    storedTask.taskType(),
                    storedTask.correlationId(),
                    clock.instant()));
        } catch (RuntimeException exception) {
            readyTaskPublishFailureCounter.increment();
            LOGGER.warn("Ready task publish failed for task {}", storedTask.id(), exception);
            return createdResult(storedTask);
        }

        StoredTaskRecord dispatchedTask = taskRecordRepository.markDispatched(storedTask.id())
                .orElseGet(() -> resolvePostReadyPublishState(storedTask.id()));

        return createdResult(dispatchedTask);
    }

    private StoredTaskRecord resolvePostReadyPublishState(long taskId) {
        StoredTaskRecord currentTask = taskRecordRepository.findById(taskId)
                .orElseThrow(() -> new IllegalStateException("Ready publish succeeded but task %d could not be reloaded".formatted(taskId)));

        if (currentTask.status() == TaskStatus.DEAD && currentTask.deadReason() == DeadReason.CANCELLED) {
            return currentTask;
        }

        throw new IllegalStateException("Ready publish succeeded but dispatched_at update failed for task %d".formatted(taskId));
    }

    @Override
    public TaskView cancel(long taskId) {
        TaskCancelDecision cancelDecision = taskRecordRepository.cancel(taskId)
                .orElseThrow(() -> new TaskNotFoundException("Task %d was not found".formatted(taskId)));

        if (cancelDecision.outcome() == TaskCancelOutcome.ACTIVE_RUNNING) {
            throw new TaskConflictException("Task is actively running");
        }

        if (cancelDecision.outcome() == TaskCancelOutcome.CANCELLED_NOW) {
            publishCancelledEvent(cancelDecision.task());
        }

        return taskViewMapper.toTaskView(cancelDecision.task());
    }

    private void publishCancelledEvent(StoredTaskRecord cancelledTask) {
        try {
            taskEventPublisher.publish(cancelledEvent(cancelledTask));
        } catch (RuntimeException exception) {
            taskCancelledPublishFailureCounter.increment();
            LOGGER.warn("Task cancelled event publish failed for task {}", cancelledTask.id(), exception);
        }
    }

    private TaskSubmissionResult handleDuplicateIdempotency(SubmitTaskRequest request, DuplicateKeyException exception) {
        String idempotencyKey = request.idempotencyKey();
        if (idempotencyKey == null) {
            throw exception;
        }

        StoredTaskRecord existingTask = taskRecordRepository.findByIdempotencyKey(idempotencyKey)
                .orElseThrow(() -> new IllegalStateException("Duplicate idempotency key was raised but no existing task was found for key %s".formatted(idempotencyKey), exception));

        if (!isMatchingReplay(request, existingTask)) {
            throw new TaskIdempotencyConflictException("Idempotency key already exists for a different task submission");
        }

        return new TaskSubmissionResult(TaskSubmissionOutcome.IDEMPOTENT_REPLAY, taskViewMapper.toTaskView(existingTask));
    }

    private boolean isMatchingReplay(SubmitTaskRequest request, StoredTaskRecord existingTask) {
        return Objects.equals(request.taskType(), existingTask.taskType())
                && jsonEquals(request.payload(), existingTask.payload())
                && scheduledTimeMatches(request, existingTask);
    }

    private boolean jsonEquals(JsonNode left, JsonNode right) {
        return Objects.equals(left, right);
    }

    private boolean scheduledTimeMatches(SubmitTaskRequest request, StoredTaskRecord existingTask) {
        return Objects.equals(
                normalizeScheduledTime(request.scheduledTime()),
                normalizeScheduledTime(existingTask.requestedScheduledTime()));
    }

    private Instant normalizeScheduledTime(Instant scheduledTime) {
        if (scheduledTime == null) {
            return null;
        }

        long micros = scheduledTime.getNano() / 1_000L;
        long nanosRemainder = scheduledTime.getNano() % 1_000L;

        long roundedMicros = micros;
        if (nanosRemainder > 500L || (nanosRemainder == 500L && (micros & 1L) == 1L)) {
            roundedMicros += 1L;
        }
        long epochSecond = scheduledTime.getEpochSecond();

        if (roundedMicros == 1_000_000L) {
            epochSecond += 1;
            roundedMicros = 0;
        }

        return Instant.ofEpochSecond(epochSecond, roundedMicros * 1_000L);
    }

    private int defaultMaxRetries() {
        return apiProperties.getMaxRetriesDefault() == null ? 5 : apiProperties.getMaxRetriesDefault();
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
