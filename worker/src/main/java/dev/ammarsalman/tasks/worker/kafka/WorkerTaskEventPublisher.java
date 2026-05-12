package dev.ammarsalman.tasks.worker.kafka;

import dev.ammarsalman.tasks.common.TopicNames;
import dev.ammarsalman.tasks.common.kafka.TaskKafkaClientSupport;
import dev.ammarsalman.tasks.common.message.TaskEventMessage;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class WorkerTaskEventPublisher {

    private final KafkaTemplate<String, TaskEventMessage> taskEventKafkaTemplate;

    public WorkerTaskEventPublisher(KafkaTemplate<String, TaskEventMessage> taskEventKafkaTemplate) {
        this.taskEventKafkaTemplate = taskEventKafkaTemplate;
    }

    public void publish(TaskEventMessage message) {
        TaskKafkaClientSupport.publishSync(
                taskEventKafkaTemplate,
                TopicNames.EVENTS,
                Long.toString(message.taskId()),
                message,
                "worker task event message");
    }
}
