package dev.ammarsalman.tasks.worker.kafka;

import dev.ammarsalman.tasks.common.TopicNames;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import java.util.concurrent.ExecutionException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class WorkerTaskEventPublisher {

    private final KafkaTemplate<String, TaskEventMessage> taskEventKafkaTemplate;

    public WorkerTaskEventPublisher(KafkaTemplate<String, TaskEventMessage> taskEventKafkaTemplate) {
        this.taskEventKafkaTemplate = taskEventKafkaTemplate;
    }

    public void publish(TaskEventMessage message) {
        try {
            taskEventKafkaTemplate.send(TopicNames.EVENTS, Long.toString(message.taskId()), message).get();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while publishing worker task event message", exception);
        } catch (ExecutionException exception) {
            throw new IllegalStateException("Failed to publish worker task event message", exception);
        }
    }
}
