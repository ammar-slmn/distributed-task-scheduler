package dev.ammarsalman.tasks.worker.consumer;

import dev.ammarsalman.tasks.common.TopicNames;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import dev.ammarsalman.tasks.worker.execution.WorkerExecutionService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

@Component
public class ReadyTaskExecutionConsumer {

    private final WorkerExecutionService workerExecutionService;

    public ReadyTaskExecutionConsumer(WorkerExecutionService workerExecutionService) {
        this.workerExecutionService = workerExecutionService;
    }

    @KafkaListener(topics = TopicNames.READY, containerFactory = "readyTaskListenerContainerFactory")
    public void consume(ReadyTaskMessage message, Acknowledgment acknowledgment) {
        workerExecutionService.process(message, acknowledgment);
    }
}
