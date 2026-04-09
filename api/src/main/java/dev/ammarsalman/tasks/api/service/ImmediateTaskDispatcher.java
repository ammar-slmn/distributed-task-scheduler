package dev.ammarsalman.tasks.api.service;

import dev.ammarsalman.tasks.api.kafka.ApiReadyTaskPublisher;
import dev.ammarsalman.tasks.api.repository.StoredTaskRecord;
import dev.ammarsalman.tasks.api.repository.TaskRecordRepository;
import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import java.time.Clock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class ImmediateTaskDispatcher {

    private static final Logger LOGGER = LoggerFactory.getLogger(ImmediateTaskDispatcher.class);

    private final TaskRecordRepository taskRecordRepository;
    private final ApiReadyTaskPublisher readyTaskPublisher;
    private final Clock clock;
    private final Counter readyTaskPublishFailureCounter;

    ImmediateTaskDispatcher(
            TaskRecordRepository taskRecordRepository,
            ApiReadyTaskPublisher readyTaskPublisher,
            Clock clock,
            MeterRegistry meterRegistry) {

        this.taskRecordRepository = taskRecordRepository;
        this.readyTaskPublisher = readyTaskPublisher;
        this.clock = clock;
        this.readyTaskPublishFailureCounter = meterRegistry.counter("tasks.api.publish.failure", "type", "ready_task");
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
        } catch (RuntimeException exception) {
            readyTaskPublishFailureCounter.increment();
            LOGGER.warn("Ready task publish failed for task {}", storedTask.id(), exception);
            return storedTask;
        }

        return taskRecordRepository.markDispatched(storedTask.id())
                .orElseGet(() -> resolvePostReadyPublishState(storedTask.id()));
    }

    private StoredTaskRecord resolvePostReadyPublishState(long taskId) {
        StoredTaskRecord currentTask = taskRecordRepository.findById(taskId)
                .orElseThrow(() -> new IllegalStateException("Ready publish succeeded but task %d could not be reloaded".formatted(taskId)));

        if (currentTask.status() == TaskStatus.DEAD && currentTask.deadReason() == DeadReason.CANCELLED) {
            return currentTask;
        }

        if (currentTask.status() == TaskStatus.RUNNING || currentTask.status() == TaskStatus.SUCCEEDED || currentTask.status() == TaskStatus.RETRYING || isWorkerOwnedDeadState(currentTask)) {
            return currentTask;
        }

        throw new IllegalStateException("Ready publish succeeded but dispatched_at update failed for task %d".formatted(taskId));
    }

    private boolean isWorkerOwnedDeadState(StoredTaskRecord currentTask) {
        return currentTask.status() == TaskStatus.DEAD && currentTask.deadReason() != null && currentTask.deadReason() != DeadReason.CANCELLED;
    }
}
