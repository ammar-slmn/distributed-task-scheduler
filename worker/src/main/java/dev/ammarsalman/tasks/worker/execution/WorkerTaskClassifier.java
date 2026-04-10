package dev.ammarsalman.tasks.worker.execution;

import dev.ammarsalman.tasks.common.DeadReason;
import dev.ammarsalman.tasks.common.TaskStatus;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRecord;
import dev.ammarsalman.tasks.worker.repository.WorkerTaskRepository;
import java.util.Optional;
import org.springframework.stereotype.Component;

@Component
public class WorkerTaskClassifier {

    private final WorkerTaskRepository workerTaskRepository;

    public WorkerTaskClassifier(WorkerTaskRepository workerTaskRepository) {
        this.workerTaskRepository = workerTaskRepository;
    }

    public WorkerRecordDecision loadAndClassify(long taskId) {
        Optional<WorkerTaskRecord> task = workerTaskRepository.findById(taskId);
        if (task.isEmpty()) {
            return WorkerRecordDecision.noAck(null, "missing authoritative row");
        }

        return classify(task.get());
    }

    WorkerRecordDecision classify(WorkerTaskRecord currentTask) {
        if (currentTask.status() == TaskStatus.SUCCEEDED) {
            return WorkerRecordDecision.ack(currentTask, "already succeeded");
        }

        if (currentTask.status() == TaskStatus.DEAD) {
            if (currentTask.deadReason() == DeadReason.CANCELLED) {
                return WorkerRecordDecision.ack(currentTask, "already dead due to cancellation");
            }
            return WorkerRecordDecision.replayDlqAndAck(currentTask, "already dead and requires DLQ replay before acknowledgment");
        }

        if (currentTask.status() == TaskStatus.RUNNING) {
            return WorkerRecordDecision.noAck(currentTask, currentTask.leaseActive()
                    ? "authoritative row is RUNNING under an active lease"
                    : "authoritative row remains RUNNING and is owned by recovery, not ready-consumer ack");
        }

        if ((currentTask.status() == TaskStatus.QUEUED || currentTask.status() == TaskStatus.RETRYING) && !currentTask.dueNow()) {
            return WorkerRecordDecision.ack(currentTask, "task is not due yet");
        }

        if (currentTask.leaseActive()) {
            return WorkerRecordDecision.noAck(currentTask, "authoritative row has an active lease");
        }

        if (isExhausted(currentTask)) {
            return WorkerRecordDecision.ack(currentTask, "task has exhausted retry budget");
        }

        return WorkerRecordDecision.proceed(currentTask);
    }

    public WorkerRecordDecision reclassifyAfterGuardMiss(long taskId, String guardDescription) {
        Optional<WorkerTaskRecord> reloadedTask = workerTaskRepository.findById(taskId);
        if (reloadedTask.isEmpty()) {
            return WorkerRecordDecision.noAck(null, guardDescription + "; authoritative row is missing");
        }

        WorkerRecordDecision decision = classify(reloadedTask.get());
        if (decision.action() == WorkerRecordAction.PROCEED) {
            return WorkerRecordDecision.noAck(reloadedTask.get(), guardDescription + "; authoritative row is still temporarily non-conclusive");
        }

        return decision;
    }

    private boolean isExhausted(WorkerTaskRecord task) {
        return (task.status() == TaskStatus.QUEUED || task.status() == TaskStatus.RETRYING)
                && task.attempts() >= task.maxRetries();
    }
}
