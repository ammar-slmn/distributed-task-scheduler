package dev.ammarsalman.tasks.worker.execution;

import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

@Service
public class WorkerExecutionService {

    private final WorkerReadyTaskProcessor workerReadyTaskProcessor;

    public WorkerExecutionService(WorkerReadyTaskProcessor workerReadyTaskProcessor) {
        this.workerReadyTaskProcessor = workerReadyTaskProcessor;
    }

    public void process(ReadyTaskMessage message, Acknowledgment acknowledgment) {
        workerReadyTaskProcessor.process(message, acknowledgment);
    }
}
