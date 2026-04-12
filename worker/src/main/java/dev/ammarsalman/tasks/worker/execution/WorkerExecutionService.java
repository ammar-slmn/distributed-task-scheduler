package dev.ammarsalman.tasks.worker.execution;

import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import org.springframework.kafka.support.Acknowledgment;

public class WorkerExecutionService {

    private final WorkerModeExecutionStrategy workerModeExecutionStrategy;

    public WorkerExecutionService(WorkerModeExecutionStrategy workerModeExecutionStrategy) {
        this.workerModeExecutionStrategy = workerModeExecutionStrategy;
    }

    public void process(ReadyTaskMessage message, Acknowledgment acknowledgment) {
        workerModeExecutionStrategy.process(message, acknowledgment);
    }
}
