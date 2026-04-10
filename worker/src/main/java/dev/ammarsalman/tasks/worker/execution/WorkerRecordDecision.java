package dev.ammarsalman.tasks.worker.execution;

import dev.ammarsalman.tasks.worker.repository.WorkerTaskRecord;

public record WorkerRecordDecision(WorkerRecordAction action, WorkerTaskRecord task, String reason) {

    static WorkerRecordDecision proceed(WorkerTaskRecord task) {
        return new WorkerRecordDecision(WorkerRecordAction.PROCEED, task, null);
    }

    static WorkerRecordDecision ack(WorkerTaskRecord task, String reason) {
        return new WorkerRecordDecision(WorkerRecordAction.ACK, task, reason);
    }

    static WorkerRecordDecision replayDlqAndAck(WorkerTaskRecord task, String reason) {
        return new WorkerRecordDecision(WorkerRecordAction.REPLAY_DLQ_AND_ACK, task, reason);
    }

    static WorkerRecordDecision noAck(WorkerTaskRecord task, String reason) {
        return new WorkerRecordDecision(WorkerRecordAction.NO_ACK, task, reason);
    }
}
