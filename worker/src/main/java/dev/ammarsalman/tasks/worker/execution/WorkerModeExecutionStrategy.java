package dev.ammarsalman.tasks.worker.execution;

import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import org.springframework.kafka.support.Acknowledgment;

public interface WorkerModeExecutionStrategy {

    void process(ReadyTaskMessage message, Acknowledgment acknowledgment);
}
