package dev.ammarsalman.tasks.scheduler.kafka;

import dev.ammarsalman.tasks.common.TopicNames;
import dev.ammarsalman.tasks.common.kafka.TaskKafkaClientSupport;
import dev.ammarsalman.tasks.common.message.ReadyTaskMessage;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class SchedulerReadyTaskPublisher {

    private final KafkaTemplate<String, ReadyTaskMessage> readyTaskKafkaTemplate;

    public SchedulerReadyTaskPublisher(KafkaTemplate<String, ReadyTaskMessage> readyTaskKafkaTemplate) {
        this.readyTaskKafkaTemplate = readyTaskKafkaTemplate;
    }

    public void publish(ReadyTaskMessage message) {
        TaskKafkaClientSupport.publishSync(
                readyTaskKafkaTemplate,
                TopicNames.READY,
                Long.toString(message.taskId()),
                message,
                "ready task message");
    }
}
