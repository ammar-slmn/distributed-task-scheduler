package dev.ammarsalman.tasks.api.service;

import dev.ammarsalman.tasks.api.dto.TaskView;
import dev.ammarsalman.tasks.api.repository.StoredTaskRecord;
import org.springframework.stereotype.Component;

@Component
class TaskViewMapper {

    TaskView toTaskView(StoredTaskRecord taskRecord) {
        return new TaskView(
                taskRecord.id(),
                taskRecord.status(),
                taskRecord.taskType(),
                taskRecord.payload(),
                taskRecord.result(),
                taskRecord.attempts(),
                taskRecord.maxRetries(),
                taskRecord.requestedScheduledTime(),
                taskRecord.dispatchedAt(),
                taskRecord.lastError(),
                taskRecord.deadReason(),
                taskRecord.idempotencyKey(),
                taskRecord.correlationId(),
                taskRecord.createdAt(),
                taskRecord.updatedAt(),
                taskRecord.startedAt(),
                taskRecord.finishedAt());
    }
}
