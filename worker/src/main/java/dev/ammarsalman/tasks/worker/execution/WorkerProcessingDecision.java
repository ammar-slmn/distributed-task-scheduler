package dev.ammarsalman.tasks.worker.execution;

public record WorkerProcessingDecision(boolean acknowledge, String reason) {

    public static WorkerProcessingDecision acknowledge(String reason) {
        return new WorkerProcessingDecision(true, reason);
    }

    public static WorkerProcessingDecision noAck(String reason) {
        return new WorkerProcessingDecision(false, reason);
    }
}
