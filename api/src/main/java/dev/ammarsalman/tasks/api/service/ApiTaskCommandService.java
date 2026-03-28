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
import dev.ammarsalman.tasks.api.repository.TaskRecordRepository;
import dev.ammarsalman.tasks.common.EventType;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import java.util.Objects;
import java.util.UUID;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.web.server.ResponseStatusException;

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
                .orElseThrow(() -> new IllegalStateException("Ready publish succeeded but dispatched_at update failed for task %d".formatted(storedTask.id())));

        return createdResult(dispatchedTask);
    }

    @Override
    public TaskView cancel(long taskId) {
        throw new ResponseStatusException(HttpStatus.NOT_IMPLEMENTED, "DELETE /tasks/{id} is not implemented in PR 3");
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
        return Objects.equals(request.scheduledTime(), existingTask.requestedScheduledTime());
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

    private TaskSubmissionResult createdResult(StoredTaskRecord storedTask) {
        return new TaskSubmissionResult(TaskSubmissionOutcome.CREATED, taskViewMapper.toTaskView(storedTask));
    }
}
