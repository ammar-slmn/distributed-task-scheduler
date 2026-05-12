package dev.ammarsalman.tasks.api.kafka;

import dev.ammarsalman.tasks.common.TopicNames;
import dev.ammarsalman.tasks.common.kafka.TaskKafkaClientSupport;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class ApiTaskEventPublisher {

    private final KafkaTemplate<String, TaskEventMessage> taskEventKafkaTemplate;

    public ApiTaskEventPublisher(KafkaTemplate<String, TaskEventMessage> taskEventKafkaTemplate) {
        this.taskEventKafkaTemplate = taskEventKafkaTemplate;
    }

    public void publish(TaskEventMessage message) {
        TaskKafkaClientSupport.publishSync(
                taskEventKafkaTemplate,
                TopicNames.EVENTS,
                Long.toString(message.taskId()),
                message,
                "task event message");
    }
}
