package dev.ammarsalman.tasks.scheduler.kafka;

import dev.ammarsalman.tasks.common.TopicNames;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import java.util.concurrent.ExecutionException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class SchedulerReadyTaskPublisher {

    private final KafkaTemplate<String, ReadyTaskMessage> readyTaskKafkaTemplate;

    public SchedulerReadyTaskPublisher(KafkaTemplate<String, ReadyTaskMessage> readyTaskKafkaTemplate) {
        this.readyTaskKafkaTemplate = readyTaskKafkaTemplate;
    }

    public void publish(ReadyTaskMessage message) {
        try {
            readyTaskKafkaTemplate.send(TopicNames.READY, Long.toString(message.taskId()), message)
                    .get();
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while publishing ready task message", exception);
        } catch (ExecutionException exception) {
            throw new IllegalStateException("Failed to publish ready task message", exception);
        }
    }
}
